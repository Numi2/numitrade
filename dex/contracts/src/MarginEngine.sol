// SPDX-License-Identifier: MIT
pragma solidity ^0.8.23;

import {IERC20} from "./interfaces/IERC20.sol";
import {MathLib} from "./libraries/MathLib.sol";
import {OptionEncoding} from "./libraries/OptionEncoding.sol";
import {OracleManager} from "./OracleManager.sol";
import {ProductRegistry} from "./ProductRegistry.sol";
import {OptionToken} from "./OptionToken.sol";
import {InsuranceFund} from "./InsuranceFund.sol";

/// @notice Minimal clearing layer for cash-settled European options (synthetic).
/// Focus: single-underlying high-leverage writers with capped mark and basic liquidation.
contract MarginEngine {
    using MathLib for int256;
    using OptionEncoding for uint256;

    IERC20 public immutable usdc;
    OracleManager public immutable oracle;
    ProductRegistry public immutable registry;
    OptionToken public immutable optionToken;
    InsuranceFund public immutable insurance;

    address public owner;

    // Risk params (bps)
    uint256 public marginBps = 500; // 5% initial on notional
    uint256 public maintenanceBps = 400; // 4% maintenance
    uint256 public timeValueBps = 500; // add 5% of spot to short mark
    uint256 public liquidationPenaltyBps = 500; // 5% of positive equity seized
    uint256 public settlementFeeBps = 25; // 0.25% on redemption

    uint256 public stalePriceMaxAge = 600; // 10 min fallback if oracle symbol not in manager

    // Accounting
    mapping(address => uint256) public collateral; // USDC 6 decimals
    mapping(address => mapping(uint256 => int256)) public positions; // optionId => signed amount
    mapping(uint256 => uint256) public settledPayoutPerOption6; // optionId => payout in USDC/option (6 decimals)
    mapping(uint256 => bool) public settled;

    // Reentrancy guard
    uint256 private unlocked = 1;
    modifier nonReentrant() {
        require(unlocked == 1, "reentrancy");
        unlocked = 2;
        _;
        unlocked = 1;
    }

    event OwnerUpdated(address indexed newOwner);
    event ParamsUpdated(uint256 marginBps, uint256 maintenanceBps, uint256 timeValueBps, uint256 liquidationPenaltyBps, uint256 settlementFeeBps);
    event Deposit(address indexed account, uint256 amount);
    event Withdraw(address indexed account, uint256 amount);
    event OptionsWritten(address indexed writer, uint256 indexed optionId, uint256 amount, address to);
    event OptionsBurned(address indexed writer, uint256 indexed optionId, uint256 amount);
    event SeriesSettled(uint256 indexed optionId, uint256 settlePriceX8, uint256 payoutPerOption6);
    event Redeemed(address indexed redeemer, uint256 indexed optionId, uint256 amount, uint256 payout, uint256 fee);
    event Liquidated(address indexed account, uint256 penalty, uint256 toLiquidator, uint256 toInsurance);

    modifier onlyOwner() {
        require(msg.sender == owner, "not owner");
        _;
    }

    constructor(
        address usdc_,
        address oracle_,
        address registry_,
        address optionToken_,
        address insurance_
    ) {
        usdc = IERC20(usdc_);
        oracle = OracleManager(oracle_);
        registry = ProductRegistry(registry_);
        optionToken = OptionToken(optionToken_);
        insurance = InsuranceFund(insurance_);
        owner = msg.sender;
    }

    // --- Admin ---
    function setOwner(address newOwner) external onlyOwner {
        require(newOwner != address(0), "zero owner");
        owner = newOwner;
        emit OwnerUpdated(newOwner);
    }

    function setParams(
        uint256 marginBps_,
        uint256 maintenanceBps_,
        uint256 timeValueBps_,
        uint256 liquidationPenaltyBps_,
        uint256 settlementFeeBps_
    ) external onlyOwner {
        require(marginBps_ > 0 && maintenanceBps_ > 0, "bad margin");
        marginBps = marginBps_;
        maintenanceBps = maintenanceBps_;
        timeValueBps = timeValueBps_;
        liquidationPenaltyBps = liquidationPenaltyBps_;
        settlementFeeBps = settlementFeeBps_;
        emit ParamsUpdated(marginBps_, maintenanceBps_, timeValueBps_, liquidationPenaltyBps_, settlementFeeBps_);
    }

    function setStalePriceMaxAge(uint256 maxAge) external onlyOwner {
        stalePriceMaxAge = maxAge;
    }

    // --- User actions ---
    function deposit(uint256 amount) external nonReentrant {
        require(amount > 0, "amount=0");
        require(usdc.transferFrom(msg.sender, address(this), amount), "transferFrom failed");
        collateral[msg.sender] += amount;
        emit Deposit(msg.sender, amount);
    }

    function withdraw(uint256 amount) external nonReentrant {
        require(amount > 0, "amount=0");
        require(collateral[msg.sender] >= amount, "insufficient collateral");
        // lightweight maintenance check on all series touched is omitted; assume user self-manages health
        collateral[msg.sender] -= amount;
        require(usdc.transfer(msg.sender, amount), "transfer failed");
        emit Withdraw(msg.sender, amount);
    }

    /// @notice Writer opens short; ERC1155 long is minted to `to`.
    function writeOptions(uint256 optionId, uint256 amount, address to) external nonReentrant {
        require(amount > 0, "amount=0");
        OptionEncoding.OptionSeries memory s = optionId.decode();
        require(block.timestamp < s.expiry, "expired");

        positions[msg.sender][optionId] -= int256(amount);
        _checkInitialMargin(msg.sender, s, optionId);

        optionToken.mint(to, optionId, amount);
        emit OptionsWritten(msg.sender, optionId, amount, to);
    }

    /// @notice Writer closes short by burning longs they hold.
    function burnOptions(uint256 optionId, uint256 amount) external nonReentrant {
        require(amount > 0, "amount=0");
        OptionEncoding.OptionSeries memory s = optionId.decode();
        optionToken.burn(msg.sender, optionId, amount);
        positions[msg.sender][optionId] += int256(amount);
        emit OptionsBurned(msg.sender, optionId, amount);
    }

    // --- Settlement ---
    function settleExpiredSeries(uint256 optionId, bytes32 symbol) public nonReentrant {
        if (settled[optionId]) return;
        OptionEncoding.OptionSeries memory s = optionId.decode();
        require(block.timestamp >= s.expiry, "not expired");
        OracleManager.Price memory p = oracle.getPrice(symbol);
        uint256 maxAge = oracle.maxAgeBySymbol(symbol);
        if (maxAge == 0) {
            maxAge = stalePriceMaxAge;
        }
        require(p.priceX8 > 0, "price missing");
        require(p.timestamp + maxAge >= block.timestamp, "stale");

        uint256 intrinsicX8 = _intrinsicX8(s, p.priceX8);
        uint256 payoutPerOption6 = (intrinsicX8 * 1e6) / 1e2; // (priceX8 * amount)/1e2 -> 6 decimals per option
        settledPayoutPerOption6[optionId] = payoutPerOption6;
        settled[optionId] = true;

        emit SeriesSettled(optionId, p.priceX8, payoutPerOption6);
    }

    function redeem(uint256 optionId, uint256 amount, bytes32 symbol) external nonReentrant {
        require(amount > 0, "amount=0");
        if (!settled[optionId]) {
            settleExpiredSeries(optionId, symbol);
        }
        uint256 payoutPer = settledPayoutPerOption6[optionId];
        uint256 gross = payoutPer * amount;
        uint256 fee = (gross * settlementFeeBps) / 10_000;
        uint256 net = gross - fee;

        optionToken.burn(msg.sender, optionId, amount);
        if (fee > 0) {
            require(usdc.transfer(address(insurance), fee), "fee transfer failed");
        }
        require(usdc.transfer(msg.sender, net), "payout transfer failed");
        emit Redeemed(msg.sender, optionId, amount, net, fee);
    }

    // --- Liquidation (single-account, coarse check on one series) ---
    function liquidate(address account, uint256 optionId, bytes32 symbol) external nonReentrant {
        int256 equity = _equity(account, optionId, symbol);
        require(equity < 0 || uint256(equity) < _maintenanceRequirement(account, optionId, symbol), "healthy");

        // close position by marking to intrinsic and zeroing
        int256 pos = positions[account][optionId];
        if (pos != 0) {
            // shorts pay intrinsic; longs get nothing extra here (handled via redeem path)
            uint256 priceX8 = _spot(symbol);
            uint256 intrinsicX8 = _intrinsicX8(optionId.decode(), priceX8);
            uint256 notionalLoss = (intrinsicX8 * MathLib.abs(pos)) / 1e2; // 6 decimals
            if (pos < 0) {
                collateral[account] = collateral[account] > notionalLoss ? collateral[account] - notionalLoss : 0;
            }
            positions[account][optionId] = 0;
        }

        uint256 penalty = (uint256(equity > 0 ? equity : int256(0)) * liquidationPenaltyBps) / 10_000;
        uint256 toLiq = (penalty * 70) / 100;
        uint256 toIns = penalty - toLiq;

        if (penalty > 0) {
            uint256 bal = collateral[account];
            if (bal < penalty) {
                penalty = bal;
                toLiq = (penalty * 70) / 100;
                toIns = penalty - toLiq;
            }
            collateral[account] -= penalty;
            if (toLiq > 0) {
                require(usdc.transfer(msg.sender, toLiq), "liq transfer failed");
            }
            if (toIns > 0) {
                require(usdc.transfer(address(insurance), toIns), "ins transfer failed");
            }
        }
        emit Liquidated(account, penalty, toLiq, toIns);
    }

    // --- Views / helpers ---
    function _spot(bytes32 symbol) internal view returns (uint256 priceX8) {
        OracleManager.Price memory p = oracle.getPrice(symbol);
        require(p.priceX8 > 0, "price missing");
        priceX8 = p.priceX8;
    }

    function _intrinsicX8(OptionEncoding.OptionSeries memory s, uint256 priceX8) internal pure returns (uint256) {
        if (s.isCall) {
            return priceX8 > s.strike ? priceX8 - s.strike : 0;
        }
        return s.strike > priceX8 ? s.strike - priceX8 : 0;
    }

    function _notionalX6(OptionEncoding.OptionSeries memory s, uint256 priceX8, uint256 amount) internal pure returns (uint256) {
        uint256 ref = priceX8 > s.strike ? priceX8 : s.strike;
        return (ref * amount) / 1e2; // convert 8-dec price * qty -> 6-dec
    }

    function _checkInitialMargin(address account, OptionEncoding.OptionSeries memory s, uint256 optionId) internal view {
        int256 pos = positions[account][optionId];
        if (pos >= 0) return; // only shorts
        uint256 priceX8 = _spot(bytes32(uint256(s.underlying)));
        uint256 qty = MathLib.abs(pos);
        uint256 notional = _notionalX6(s, priceX8, qty);
        uint256 intrinsicX8 = _intrinsicX8(s, priceX8);
        uint256 intrinsic6 = (intrinsicX8 * qty) / 1e2;
        uint256 req = (notional * marginBps) / 10_000;
        if (req < intrinsic6) req = intrinsic6;
        require(collateral[account] >= req, "margin");
    }

    function _maintenanceRequirement(address account, uint256 optionId, bytes32 symbol) internal view returns (uint256) {
        int256 pos = positions[account][optionId];
        if (pos >= 0) return 0;
        OptionEncoding.OptionSeries memory s = optionId.decode();
        uint256 priceX8 = _spot(symbol);
        uint256 qty = MathLib.abs(pos);
        uint256 notional = _notionalX6(s, priceX8, qty);
        uint256 intrinsic6 = (_intrinsicX8(s, priceX8) * qty) / 1e2;
        uint256 req = (notional * maintenanceBps) / 10_000;
        if (req < intrinsic6) req = intrinsic6;
        return req;
    }

    function _equity(address account, uint256 optionId, bytes32 symbol) internal view returns (int256) {
        int256 eq = int256(collateral[account]);
        int256 pos = positions[account][optionId];
        if (pos == 0) return eq;
        OptionEncoding.OptionSeries memory s = optionId.decode();
        uint256 priceX8 = _spot(symbol);
        uint256 qty = MathLib.abs(pos);
        uint256 intrinsic6 = (_intrinsicX8(s, priceX8) * qty) / 1e2;
        uint256 timeVal6 = (priceX8 * qty * timeValueBps) / 1e2 / 10_000;
        uint256 mark = intrinsic6 + timeVal6;
        if (pos > 0) {
            eq += int256(mark);
        } else {
            eq -= int256(mark);
        }
        return eq;
    }
}
// SPDX-License-Identifier: MIT
pragma solidity ^0.8.20;

import "../lib/openzeppelin-contracts/contracts/access/Ownable.sol";
import "../lib/openzeppelin-contracts/contracts/security/ReentrancyGuard.sol";
import "../lib/openzeppelin-contracts/contracts/security/Pausable.sol";
import "../lib/openzeppelin-contracts/contracts/token/ERC20/utils/SafeERC20.sol";
import "../lib/openzeppelin-contracts/contracts/token/ERC20/IERC20.sol";

import "./OptionToken.sol";
import "./OracleManager.sol";
import "./ProductRegistry.sol";
import "./InsuranceFund.sol";
import "./interfaces/IPriceOracle.sol";
import "./libraries/OptionEncoding.sol";

/// @notice Central clearinghouse for synthetic European options.
/// - Collateral: USDC (6 decimals) in v1.
/// - Prices: oracle returns 8 decimals; strikes use the same scale.
/// - One ERC1155 OptionToken represents all long options; shorts are tracked here.
contract MarginEngine is Ownable, ReentrancyGuard, Pausable {
    using SafeERC20 for IERC20;
    using OptionEncoding for OptionEncoding.OptionSeries;

    IERC20 public immutable collateral; // USDC
    OracleManager public immutable oracleManager;
    OptionToken public immutable optionToken;
    ProductRegistry public immutable productRegistry;
    InsuranceFund public insuranceFund;

    address public feeRecipient;
    address public riskManager;

    struct Account {
        uint256 collateralBalance; // in collateral decimals (6)
        mapping(uint256 => int256) positions; // net position per option id
        uint256[] positionList;
        mapping(uint256 => uint256) positionIndexPlusOne; // 0 = not present, otherwise index+1
    }

    struct Settlement {
        uint256 priceX8;
        uint256 payoutPerOption; // collateral decimals per option
        bool settled;
    }

    mapping(address => Account) private accounts;
    mapping(uint256 => Settlement) public settlements;

    uint256 public initialMarginFactorBpsCall;
    uint256 public initialMarginFactorBpsPut;
    uint256 public maintenanceMarginFactorBps;
    uint256 public liquidationFeeBps;
    uint256 public settlementFeeBps;
    uint256 public protocolFeeBps;
    uint256 public timeValueBps; // extrinsic buffer on top of intrinsic for marking shorts

    uint256 public constant PRICE_DECIMALS = 1e8;
    uint256 public constant COLLATERAL_DECIMALS = 1e6;

    event Deposit(address indexed user, uint256 amount);
    event Withdraw(address indexed user, uint256 amount);
    event OptionsWritten(address indexed writer, uint256 indexed optionId, uint256 amount, uint256 feeCharged);
    event OptionsBurned(address indexed user, uint256 indexed optionId, uint256 amount);
    event SeriesSettled(uint256 indexed optionId, uint256 settlementPriceX8, uint256 payoutPerOption);
    event Redeemed(address indexed user, uint256 indexed optionId, uint256 amount, uint256 payout, uint256 fee);
    event Liquidated(address indexed user, address indexed liquidator, int256 equityBefore, uint256 penalty, uint256 shortfall);
    event RiskParamsUpdated(uint256 imCall, uint256 imPut, uint256 mm, uint256 liqFee, uint256 settleFee, uint256 protocolFee, uint256 timeValueBps);
    event RiskManagerUpdated(address indexed newManager);
    event InsuranceFundUpdated(address indexed newFund);
    event FeeRecipientUpdated(address indexed newRecipient);

    modifier onlyRiskManager() {
        require(msg.sender == riskManager, "MarginEngine: not risk manager");
        _;
    }

    constructor(
        address _collateral,
        address _oracleManager,
        address _optionToken,
        address _productRegistry,
        address _feeRecipient,
        address _riskManager,
        address _insuranceFund
    ) {
        require(_collateral != address(0), "MarginEngine: collateral missing");
        require(_oracleManager != address(0), "MarginEngine: oracle missing");
        require(_optionToken != address(0), "MarginEngine: option token missing");
        require(_productRegistry != address(0), "MarginEngine: registry missing");
        require(_feeRecipient != address(0), "MarginEngine: fee recipient missing");
        require(_riskManager != address(0), "MarginEngine: risk manager missing");

        collateral = IERC20(_collateral);
        oracleManager = OracleManager(_oracleManager);
        optionToken = OptionToken(_optionToken);
        productRegistry = ProductRegistry(_productRegistry);
        feeRecipient = _feeRecipient;
        riskManager = _riskManager;
        insuranceFund = InsuranceFund(_insuranceFund);

        initialMarginFactorBpsCall = 1500; // 15%
        initialMarginFactorBpsPut = 2000; // 20%
        maintenanceMarginFactorBps = 750; // 7.5%
        liquidationFeeBps = 500; // 5% of positive equity seized
        settlementFeeBps = 25; // 0.25% of payout
        protocolFeeBps = 10; // 0.10% on writes
        timeValueBps = 500; // add 5% of spot as time value for marking
    }

    // --------------------------- User actions ---------------------------

    function deposit(uint256 amount) external whenNotPaused nonReentrant {
        require(amount > 0, "MarginEngine: amount zero");
        accounts[msg.sender].collateralBalance += amount;
        collateral.safeTransferFrom(msg.sender, address(this), amount);
        emit Deposit(msg.sender, amount);
    }

    function withdraw(uint256 amount) external nonReentrant {
        require(amount > 0, "MarginEngine: amount zero");
        Account storage account = accounts[msg.sender];
        require(account.collateralBalance >= amount, "MarginEngine: insufficient collateral");
        account.collateralBalance -= amount;
        require(_isAccountHealthy(msg.sender, false), "MarginEngine: unhealthy after withdraw");
        collateral.safeTransfer(msg.sender, amount);
        emit Withdraw(msg.sender, amount);
    }

    /// @notice Writer opens a short; long tokens are minted to `to`.
    function writeOptions(uint256 optionId, uint256 amount, address to) external whenNotPaused nonReentrant {
        require(amount > 0, "MarginEngine: amount zero");
        require(productRegistry.seriesExists(optionId), "MarginEngine: invalid series");
        OptionEncoding.OptionSeries memory s = productRegistry.series(optionId);
        require(block.timestamp < s.expiry, "MarginEngine: expired");

        // Fee on notional
        uint256 notional6 = _optionNotionalValue(s, _spot(s), amount);
        uint256 fee = (notional6 * protocolFeeBps) / 10_000;
        _deductFee(msg.sender, fee);

        _modifyPosition(msg.sender, optionId, -int256(amount));
        optionToken.mint(to, optionId, amount, "");

        require(_isAccountHealthy(msg.sender, true), "MarginEngine: initial margin breach");
        emit OptionsWritten(msg.sender, optionId, amount, fee);
    }

    /// @notice Burn long tokens and close an equivalent portion of the caller's short position.
    function burnToCloseShort(uint256 optionId, uint256 amount) external nonReentrant {
        require(amount > 0, "MarginEngine: amount zero");
        require(productRegistry.seriesExists(optionId), "MarginEngine: invalid series");
        Account storage account = accounts[msg.sender];
        int256 pos = account.positions[optionId];
        require(pos < 0 && uint256(-pos) >= amount, "MarginEngine: not short enough");

        optionToken.burn(msg.sender, optionId, amount);
        _modifyPosition(msg.sender, optionId, int256(amount));

        require(_isAccountHealthy(msg.sender, false), "MarginEngine: unhealthy after burn");
        emit OptionsBurned(msg.sender, optionId, amount);
    }

    /// @notice Fix the terminal price for an expired series.
    function settleExpiredSeries(uint256 optionId) external nonReentrant {
        require(productRegistry.seriesExists(optionId), "MarginEngine: invalid series");
        require(productRegistry.isExpired(optionId), "MarginEngine: not beyond buffer");
        Settlement storage st = settlements[optionId];
        require(!st.settled, "MarginEngine: already settled");

        OptionEncoding.OptionSeries memory s = productRegistry.series(optionId);
        uint256 priceX8 = oracleManager.getPriceStrict(s.underlying);
        uint256 intrinsicX8 = _intrinsic(priceX8, s);
        uint256 payoutPerOption = (intrinsicX8 * COLLATERAL_DECIMALS) / PRICE_DECIMALS;

        st.priceX8 = priceX8;
        st.payoutPerOption = payoutPerOption;
        st.settled = true;

        emit SeriesSettled(optionId, priceX8, payoutPerOption);
    }

    /// @notice Burn long tokens for settled payout.
    function redeem(uint256 optionId, uint256 amount) external nonReentrant {
        require(amount > 0, "MarginEngine: amount zero");
        Settlement memory st = settlements[optionId];
        require(st.settled, "MarginEngine: not settled");

        optionToken.burn(msg.sender, optionId, amount);

        uint256 gross = st.payoutPerOption * amount;
        uint256 fee = (gross * settlementFeeBps) / 10_000;
        uint256 net = gross - fee;

        collateral.safeTransfer(msg.sender, net);
        if (fee > 0) {
            collateral.safeTransfer(feeRecipient, fee);
        }

        // Update accounting if the redeemer tracked longs in positions.
        Account storage account = accounts[msg.sender];
        int256 pos = account.positions[optionId];
        if (pos > 0) {
            int256 reduction = pos >= int256(amount) ? int256(amount) : pos;
            _modifyPosition(msg.sender, optionId, -reduction);
        }

        emit Redeemed(msg.sender, optionId, amount, net, fee);
    }

    // --------------------------- Risk management ---------------------------

    function liquidate(address user) external nonReentrant {
        (int256 equity, int256 positionValue) = _accountEquity(user);
        uint256 maintenanceReq = _accountMarginRequirement(user, false);
        require(equity < int256(maintenanceReq), "MarginEngine: account healthy");

        uint256 penalty;
        uint256 shortfall;
        uint256 paidToLiquidator;
        uint256 paidToInsurance;

        if (equity > 0) {
            penalty = (uint256(equity) * liquidationFeeBps) / 10_000;
            uint256 remaining = uint256(equity) - penalty;
            _setCollateral(user, remaining);
            // 70% to liquidator, 30% to insurance.
            paidToLiquidator = (penalty * 70) / 100;
            paidToInsurance = penalty - paidToLiquidator;
            if (paidToLiquidator > 0) {
                collateral.safeTransfer(msg.sender, paidToLiquidator);
            }
            if (paidToInsurance > 0) {
                collateral.safeTransfer(address(insuranceFund), paidToInsurance);
            }
        } else {
            shortfall = uint256(-equity);
            _setCollateral(user, 0);
            if (shortfall > 0) {
                uint256 covered = insuranceFund.provideCoverage(address(this), shortfall);
                if (covered < shortfall) {
                    // Uncovered remains as bad debt; system absorbs via reduced reserves.
                    shortfall = shortfall - covered;
                } else {
                    shortfall = 0;
                }
            }
        }

        _clearPositions(user);

        emit Liquidated(user, msg.sender, equity, penalty, shortfall);
    }

    function getAccountEquity(address user) external view returns (int256) {
        (int256 equity,) = _accountEquity(user);
        return equity;
    }

    function getAccountMarginRequirement(address user, bool initial) external view returns (uint256) {
        return _accountMarginRequirement(user, initial);
    }

    function isAccountHealthy(address user) external view returns (bool) {
        return _isAccountHealthy(user, false);
    }

    // --------------------------- Admin ---------------------------

    function setRiskParams(
        uint256 imCall,
        uint256 imPut,
        uint256 mm,
        uint256 liqFee,
        uint256 settleFee,
        uint256 protoFee,
        uint256 _timeValueBps
    ) external onlyRiskManager {
        initialMarginFactorBpsCall = imCall;
        initialMarginFactorBpsPut = imPut;
        maintenanceMarginFactorBps = mm;
        liquidationFeeBps = liqFee;
        settlementFeeBps = settleFee;
        protocolFeeBps = protoFee;
        timeValueBps = _timeValueBps;
        emit RiskParamsUpdated(imCall, imPut, mm, liqFee, settleFee, protoFee, _timeValueBps);
    }

    function setInsuranceFund(address newFund) external onlyOwner {
        insuranceFund = InsuranceFund(newFund);
        emit InsuranceFundUpdated(newFund);
    }

    function setFeeRecipient(address newRecipient) external onlyOwner {
        feeRecipient = newRecipient;
        emit FeeRecipientUpdated(newRecipient);
    }

    function setRiskManager(address newManager) external onlyOwner {
        riskManager = newManager;
        emit RiskManagerUpdated(newManager);
    }

    function pause() external onlyOwner {
        _pause();
    }

    function unpause() external onlyOwner {
        _unpause();
    }

    // --------------------------- Internal helpers ---------------------------

    function _deductFee(address user, uint256 fee) internal {
        if (fee == 0) return;
        Account storage account = accounts[user];
        require(account.collateralBalance >= fee, "MarginEngine: collateral < fee");
        account.collateralBalance -= fee;
        collateral.safeTransfer(feeRecipient, fee);
    }

    function _modifyPosition(address user, uint256 optionId, int256 delta) internal {
        Account storage account = accounts[user];
        int256 newPos = account.positions[optionId] + delta;
        account.positions[optionId] = newPos;

        uint256 idxPlusOne = account.positionIndexPlusOne[optionId];
        if (newPos != 0 && idxPlusOne == 0) {
            account.positionList.push(optionId);
            account.positionIndexPlusOne[optionId] = account.positionList.length;
        } else if (newPos == 0 && idxPlusOne > 0) {
            uint256 idx = idxPlusOne - 1;
            uint256 lastId = account.positionList[account.positionList.length - 1];
            account.positionList[idx] = lastId;
            account.positionIndexPlusOne[lastId] = idx + 1;
            account.positionList.pop();
            account.positionIndexPlusOne[optionId] = 0;
        }
    }

    function _clearPositions(address user) internal {
        Account storage account = accounts[user];
        uint256 len = account.positionList.length;
        for (uint256 i = 0; i < len; i++) {
            uint256 optionId = account.positionList[i];
            account.positions[optionId] = 0;
            account.positionIndexPlusOne[optionId] = 0;
        }
        delete account.positionList;
    }

    function _setCollateral(address user, uint256 newCollateral) internal {
        accounts[user].collateralBalance = newCollateral;
    }

    function _isAccountHealthy(address user, bool initial) internal view returns (bool) {
        (int256 equity,) = _accountEquity(user);
        if (equity < 0) {
            return false;
        }
        uint256 requirement = _accountMarginRequirement(user, initial);
        return equity >= int256(requirement);
    }

    function _accountEquity(address user) internal view returns (int256 equity, int256 positionValue) {
        Account storage account = accounts[user];
        equity = int256(account.collateralBalance);
        uint256 len = account.positionList.length;
        for (uint256 i = 0; i < len; i++) {
            uint256 optionId = account.positionList[i];
            int256 val = _positionValue(optionId, account.positions[optionId]);
            positionValue += val;
            equity += val;
        }
    }

    function _accountMarginRequirement(address user, bool initial) internal view returns (uint256 requirement) {
        Account storage account = accounts[user];
        uint256 len = account.positionList.length;
        for (uint256 i = 0; i < len; i++) {
            uint256 optionId = account.positionList[i];
            int256 size = account.positions[optionId];
            if (size >= 0) {
                continue; // longs do not add to margin requirement
            }
            uint256 priceX8 = _priceForMargin(optionId);
            OptionEncoding.OptionSeries memory s = productRegistry.series(optionId);
            uint256 marginBps = initial
                ? (s.isCall ? initialMarginFactorBpsCall : initialMarginFactorBpsPut)
                : maintenanceMarginFactorBps;
            uint256 notional6 = _optionNotionalValue(s, priceX8, uint256(-size));
            uint256 margin = (notional6 * marginBps) / 10_000;
            // Ensure margin covers intrinsic worst-case as well
            uint256 intrinsic6 = (_intrinsic(priceX8, s) * uint256(-size) * COLLATERAL_DECIMALS) / PRICE_DECIMALS;
            if (margin < intrinsic6) {
                margin = intrinsic6;
            }
            requirement += margin;
        }
    }

    function _positionValue(uint256 optionId, int256 size) internal view returns (int256) {
        if (size == 0) return 0;
        OptionEncoding.OptionSeries memory s = productRegistry.series(optionId);
        uint256 payout6 = settlements[optionId].settled
            ? settlements[optionId].payoutPerOption
            : (_optionMark(_priceForMargin(optionId), s) * COLLATERAL_DECIMALS) / PRICE_DECIMALS;
        int256 val = int256(payout6) * size;
        return val;
    }

    function _optionMark(uint256 priceX8, OptionEncoding.OptionSeries memory s) internal view returns (uint256) {
        uint256 intrinsicX8 = _intrinsic(priceX8, s);
        uint256 extrinsicX8 = (priceX8 * timeValueBps) / 10_000;
        return intrinsicX8 + extrinsicX8;
    }

    function _intrinsic(uint256 priceX8, OptionEncoding.OptionSeries memory s) internal pure returns (uint256) {
        if (s.isCall) {
            return priceX8 > s.strike ? priceX8 - s.strike : 0;
        }
        return s.strike > priceX8 ? s.strike - priceX8 : 0;
    }

    function _optionNotionalValue(OptionEncoding.OptionSeries memory s, uint256 priceX8, uint256 amount)
        internal
        pure
        returns (uint256)
    {
        uint256 reference = priceX8 > s.strike ? priceX8 : s.strike;
        return (reference * amount * COLLATERAL_DECIMALS) / PRICE_DECIMALS;
    }

    function _priceForMargin(uint256 optionId) internal view returns (uint256 priceX8) {
        Settlement memory st = settlements[optionId];
        if (st.settled) {
            return st.priceX8;
        }
        OptionEncoding.OptionSeries memory s = productRegistry.series(optionId);
        priceX8 = oracleManager.getPriceStrict(s.underlying);
    }

    function _spot(OptionEncoding.OptionSeries memory s) internal view returns (uint256 priceX8) {
        priceX8 = oracleManager.getPriceStrict(s.underlying);
    }
}


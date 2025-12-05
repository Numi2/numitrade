// SPDX-License-Identifier: MIT
pragma solidity ^0.8.23;

import {ICollateralVault} from "./interfaces/ICollateralVault.sol";
import {IOracleRegistry} from "./interfaces/IOracleRegistry.sol";
import {IMatcherRegistry} from "./interfaces/IMatcherRegistry.sol";
import {MathLib} from "./libraries/MathLib.sol";

/// @notice Synthetic European options desk (cash-settled). Optimized for off-chain matching and single-call settlement.
contract OptionsDesk {
    using MathLib for int256;

    struct Series {
        bytes32 asset; // oracle key, e.g., keccak256("TSLA")
        uint64 expiry;
        bool isCall;
        uint256 strikeX18;
        uint256 maxPayoffX18; // cap per unit to bound writer risk
        uint256 settlePriceX18;
        bool settled;
        // Optional overrides; zero means use global defaults
        uint256 overrideMakerFeeBps;
        uint256 overrideTakerFeeBps;
        uint256 overrideWriterMarginFactorBps;
        uint256 overrideMaxOracleAge;
    }

    ICollateralVault public immutable vault;
    IOracleRegistry public immutable oracle;
    IMatcherRegistry public immutable matchers;

    address public owner;
    address public feeRecipient;
    uint256 public makerFeeBps = 1;
    uint256 public takerFeeBps = 3;
    uint256 public writerMarginFactorBps = 500; // 5% of capped payoff -> ~20x effective writer leverage
    uint256 public maxOracleAge = 300; // 5 minutes

    uint256 public nextSeriesId = 1;
    mapping(uint256 => Series) public series;
    mapping(address => mapping(uint256 => int256)) public positions; // signed size in 1e6

    // Reentrancy guard
    uint256 private unlocked = 1;
    modifier nonReentrant() {
        require(unlocked == 1, "reentrancy");
        unlocked = 2;
        _;
        unlocked = 1;
    }

    event SeriesCreated(uint256 indexed seriesId, bytes32 asset, uint256 strikeX18, uint64 expiry, bool isCall, uint256 maxPayoffX18);
    event Trade(address indexed trader, uint256 indexed seriesId, int256 sizeDelta, uint256 priceX18, uint256 fee);
    event SeriesSettled(uint256 indexed seriesId, uint256 settlePriceX18);
    event PositionSettled(address indexed trader, uint256 indexed seriesId, int256 size, int256 pnl);
    event ParamsUpdated(uint256 makerFeeBps, uint256 takerFeeBps, uint256 writerMarginFactorBps, uint256 maxOracleAge);
    event FeeRecipientUpdated(address indexed newFeeRecipient);
    event OwnerUpdated(address indexed newOwner);

    modifier onlyOwner() {
        require(msg.sender == owner, "not owner");
        _;
    }

    modifier onlyMatcher() {
        require(matchers.isMatcher(msg.sender), "not matcher");
        _;
    }

    constructor(address vault_, address oracle_, address matcherRegistry_) {
        vault = ICollateralVault(vault_);
        oracle = IOracleRegistry(oracle_);
        matchers = IMatcherRegistry(matcherRegistry_);
        owner = msg.sender;
        feeRecipient = msg.sender;
    }

    // --- Admin ---
    function setOwner(address newOwner) external onlyOwner {
        require(newOwner != address(0), "zero owner");
        owner = newOwner;
        emit OwnerUpdated(newOwner);
    }

    function setParams(
        uint256 makerFeeBps_,
        uint256 takerFeeBps_,
        uint256 writerMarginFactorBps_,
        uint256 maxOracleAge_
    ) external onlyOwner {
        require(writerMarginFactorBps_ > 0, "margin factor=0");
        require(maxOracleAge_ > 0, "oracle age=0");
        makerFeeBps = makerFeeBps_;
        takerFeeBps = takerFeeBps_;
        writerMarginFactorBps = writerMarginFactorBps_;
        maxOracleAge = maxOracleAge_;
        emit ParamsUpdated(makerFeeBps_, takerFeeBps_, writerMarginFactorBps_, maxOracleAge_);
    }

    function setFeeRecipient(address newFeeRecipient) external onlyOwner {
        require(newFeeRecipient != address(0), "zero feeRecipient");
        feeRecipient = newFeeRecipient;
        emit FeeRecipientUpdated(newFeeRecipient);
    }

    function createSeries(
        bytes32 asset,
        uint256 strikeX18,
        uint64 expiry,
        bool isCall,
        uint256 maxPayoffX18
    ) external onlyOwner returns (uint256 id) {
        require(strikeX18 > 0, "strike=0");
        require(expiry > block.timestamp, "expiry past");
        require(maxPayoffX18 > 0, "cap=0");
        id = nextSeriesId++;
        series[id] = Series({
            asset: asset,
            expiry: expiry,
            isCall: isCall,
            strikeX18: strikeX18,
            maxPayoffX18: maxPayoffX18,
            settlePriceX18: 0,
            settled: false,
            overrideMakerFeeBps: 0,
            overrideTakerFeeBps: 0,
            overrideWriterMarginFactorBps: 0,
            overrideMaxOracleAge: 0
        });
        emit SeriesCreated(id, asset, strikeX18, expiry, isCall, maxPayoffX18);
    }

    function setSeriesOverrides(
        uint256 seriesId,
        uint256 makerFeeBps_,
        uint256 takerFeeBps_,
        uint256 writerMarginFactorBps_,
        uint256 maxOracleAge_
    ) external onlyOwner {
        Series storage s = series[seriesId];
        require(s.expiry != 0, "series missing");
        s.overrideMakerFeeBps = makerFeeBps_;
        s.overrideTakerFeeBps = takerFeeBps_;
        s.overrideWriterMarginFactorBps = writerMarginFactorBps_;
        s.overrideMaxOracleAge = maxOracleAge_;
    }

    // --- Trading ---
    function trade(
        address trader,
        uint256 seriesId,
        int256 sizeDelta,
        uint256 priceX18,
        bool isMaker
    ) external onlyMatcher nonReentrant returns (int256 feePaid) {
        require(sizeDelta != 0, "sizeDelta=0");
        Series storage s = series[seriesId];
        require(s.expiry != 0, "series missing");
        require(block.timestamp < s.expiry, "expired");

        int256 newSize = positions[trader][seriesId] + sizeDelta;
        positions[trader][seriesId] = newSize;

        uint256 notionalPremium = (MathLib.abs(sizeDelta) * priceX18) / 1e18;
        uint256 feeBps = isMaker ? _makerFeeBps(s) : _takerFeeBps(s);
        feePaid = int256((notionalPremium * feeBps) / 1e4);

        if (sizeDelta > 0) {
            // Buyer pays premium; fee sent to protocol
            vault.applyPnl(trader, -int256(notionalPremium), true);
        } else {
            // Writer receives premium; fee sent to protocol
            vault.applyPnl(trader, int256(notionalPremium), true);
        }
        if (feePaid != 0) {
            vault.payOut(trader, feeRecipient, uint256(MathLib.abs(feePaid)));
        }

        _checkWriterMargin(trader, s, newSize);
        emit Trade(trader, seriesId, sizeDelta, priceX18, uint256(feePaid));
    }

    // --- Settlement ---
    function settleSeries(uint256 seriesId) public nonReentrant {
        Series storage s = series[seriesId];
        require(!s.settled, "settled");
        require(block.timestamp >= s.expiry, "not expired");
        IOracleRegistry.Price memory p = oracle.getPrice(s.asset);
        require(oracle.isFresh(s.asset, _maxOracleAge(s)), "stale price");
        s.settlePriceX18 = p.priceX18;
        s.settled = true;
        emit SeriesSettled(seriesId, p.priceX18);
    }

    function settlePosition(address trader, uint256 seriesId) external nonReentrant returns (int256 pnl) {
        Series storage s = series[seriesId];
        if (!s.settled) {
            settleSeries(seriesId);
        }
        int256 size = positions[trader][seriesId];
        require(size != 0, "no position");
        positions[trader][seriesId] = 0;

        uint256 intrinsic = s.isCall
            ? (s.settlePriceX18 > s.strikeX18 ? s.settlePriceX18 - s.strikeX18 : 0)
            : (s.settlePriceX18 < s.strikeX18 ? s.strikeX18 - s.settlePriceX18 : 0);
        if (intrinsic > s.maxPayoffX18) {
            intrinsic = s.maxPayoffX18;
        }

        pnl = (size * int256(intrinsic)) / 1e18; // long gets +, short gets -
        if (pnl != 0) {
            vault.applyPnl(trader, pnl, true);
        }
        emit PositionSettled(trader, seriesId, size, pnl);
    }

    // --- Internal ---
    function _checkWriterMargin(address trader, Series storage s, int256 newSize) internal view {
        if (newSize >= 0) return; // only shorts need margin
        uint256 shortAbs = MathLib.abs(newSize);
        uint256 cappedPayoff = s.maxPayoffX18;
        uint256 maxLoss = (shortAbs * cappedPayoff) / 1e18;
        uint256 required = (maxLoss * _writerMarginFactorBps(s)) / 1e4;
        int256 equity = vault.marginBalance(trader);
        require(equity >= int256(required), "margin");
    }

    function _makerFeeBps(Series storage s) internal view returns (uint256) {
        return s.overrideMakerFeeBps > 0 ? s.overrideMakerFeeBps : makerFeeBps;
    }

    function _takerFeeBps(Series storage s) internal view returns (uint256) {
        return s.overrideTakerFeeBps > 0 ? s.overrideTakerFeeBps : takerFeeBps;
    }

    function _writerMarginFactorBps(Series storage s) internal view returns (uint256) {
        return s.overrideWriterMarginFactorBps > 0 ? s.overrideWriterMarginFactorBps : writerMarginFactorBps;
    }

    function _maxOracleAge(Series storage s) internal view returns (uint256) {
        return s.overrideMaxOracleAge > 0 ? s.overrideMaxOracleAge : maxOracleAge;
    }
}

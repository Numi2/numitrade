// SPDX-License-Identifier: MIT
pragma solidity ^0.8.24;

import "./PerpInterfaces.sol";

/// @title ZEC/USDC Perpetual (low-latency match-first design)
/// @notice Optimized for off-chain matching + on-chain risk and settlement.
contract ZecUsdcPerp is ReentrancyGuard {
    using PerpMath for int256;

    struct Position {
        int256 size; // positive = long, negative = short, in contracts
        uint256 margin; // USDC locked as isolated margin
        int256 entryNotional; // signed notionals for PnL calc
        int256 cumulativeFunding; // funding snapshot at last update
        int256 realizedPnl;
    }

    IERC20 public immutable usdc;
    IPriceOracle public oracle;
    IMatcherRegistry public matcherRegistry;
    address public riskGuardian;

    // funding: signed rate per second scaled 1e18, cumulative also 1e18
    int256 public fundingRateX18;
    int256 public cumulativeFundingX18;
    uint256 public lastFundingTime;

    // risk params (bps)
    uint256 public constant MAINT_MARGIN_BPS = 500; // 5%
    uint256 public constant INITIAL_MARGIN_BPS = 1000; // 10%
    uint256 public constant MAX_SLIPPAGE_BPS = 120; // 1.2%
    uint256 public constant MAX_LEVERAGE_BPS = 2000; // 20x notional vs margin
    uint256 public constant ONE_BPS = 10_000;

    mapping(address => Position) public positions;

    event Deposit(address indexed trader, uint256 amount);
    event Withdraw(address indexed trader, uint256 amount);
    event Trade(address indexed trader, int256 sizeDelta, uint256 price, int256 newSize, uint256 margin);
    event FundingUpdated(int256 rateX18, int256 cumulativeFundingX18, uint256 timestamp);
    event Liquidation(address indexed trader, address indexed keeper, uint256 price, int256 size, int256 pnl);
    event OracleUpdated(address indexed oracle);
    event MatcherRegistryUpdated(address indexed registry);
    event RiskGuardianUpdated(address indexed guardian);

    modifier onlyRisk() {
        require(msg.sender == riskGuardian, "not risk");
        _;
    }

    modifier onlyMatcher() {
        require(address(matcherRegistry) == address(0) || matcherRegistry.isMatcher(msg.sender), "not matcher");
        _;
    }

    constructor(IERC20 _usdc, IPriceOracle _oracle, IMatcherRegistry _registry, address _riskGuardian) {
        usdc = _usdc;
        oracle = _oracle;
        matcherRegistry = _registry;
        riskGuardian = _riskGuardian;
        lastFundingTime = block.timestamp;
    }

    // --- admin ---

    function setOracle(IPriceOracle _oracle) external onlyRisk {
        oracle = _oracle;
        emit OracleUpdated(address(_oracle));
    }

    function setMatcherRegistry(IMatcherRegistry _registry) external onlyRisk {
        matcherRegistry = _registry;
        emit MatcherRegistryUpdated(address(_registry));
    }

    function setRiskGuardian(address guardian) external onlyRisk {
        riskGuardian = guardian;
        emit RiskGuardianUpdated(guardian);
    }

    /// @notice keeper pushes funding rate (signed, per second, 1e18).
    function pushFundingRate(int256 rateX18) external onlyRisk {
        _accrueFunding();
        fundingRateX18 = rateX18;
        emit FundingUpdated(rateX18, cumulativeFundingX18, block.timestamp);
    }

    // --- user margin ---

    function deposit(uint256 amount) external nonReentrant {
        require(amount > 0, "amount=0");
        require(usdc.transferFrom(msg.sender, address(this), amount), "transferFrom fail");
        Position storage p = positions[msg.sender];
        p.margin += amount;
        emit Deposit(msg.sender, amount);
    }

    function withdraw(uint256 amount) external nonReentrant {
        Position storage p = positions[msg.sender];
        require(amount > 0 && amount <= p.margin, "invalid amount");
        _accrueFunding();
        _settleFunding(p);
        p.margin -= amount;
        require(_isSafe(p), "unsafe");
        require(usdc.transfer(msg.sender, amount), "transfer fail");
        emit Withdraw(msg.sender, amount);
    }

    // --- trading ---

    /// @notice Trades are matched off-chain; matcher passes signed size and price.
    /// @param sizeDelta change in contracts (positive long, negative short)
    /// @param price execution price (USDC, 6 decimals)
    /// @param maxSlippageBps user tolerance vs oracle/mark
    function trade(int256 sizeDelta, uint256 price, uint256 maxSlippageBps) external nonReentrant onlyMatcher {
        require(sizeDelta != 0, "no delta");
        require(maxSlippageBps <= MAX_SLIPPAGE_BPS, "slip too high");
        _accrueFunding();

        Position storage p = positions[tx.origin]; // user signs with origin in off-chain layer
        _settleFunding(p);

        (uint256 mark, ) = oracle.latestPrice();
        require(mark > 0, "bad oracle");

        // slippage guard
        uint256 markUsdc = mark / 1e2; // convert 8dec to 6dec
        uint256 allowed = (markUsdc * (ONE_BPS + maxSlippageBps)) / ONE_BPS;
        uint256 floorPx = (markUsdc * (ONE_BPS - maxSlippageBps)) / ONE_BPS;
        if (sizeDelta > 0) require(price <= allowed, "long px too high");
        else require(price >= floorPx, "short px too low");

        int256 newSize = p.size + sizeDelta;
        int256 pnl = _realizedPnl(p.size, sizeDelta, price, p.entryNotional);

        // update position
        p.entryNotional = _nextEntryNotional(p.size, sizeDelta, price, p.entryNotional);
        p.size = newSize;
        p.realizedPnl += pnl;

        // margin impact: realized pnl can increase margin, losses burn margin
        if (p.realizedPnl > 0) {
          p.margin += uint256(p.realizedPnl);
          p.realizedPnl = 0;
        } else if (p.realizedPnl < 0) {
          uint256 loss = uint256(-p.realizedPnl);
          require(loss <= p.margin, "margin depleted");
          p.margin -= loss;
          p.realizedPnl = 0;
        }

        // leverage & safety checks
        uint256 notional = (newSize.abs() * price) / 1e6;
        uint256 maxNotional = (p.margin * MAX_LEVERAGE_BPS) / ONE_BPS;
        require(notional <= maxNotional, "leverage");
        require(_isSafe(p), "post-trade unsafe");
        emit Trade(tx.origin, sizeDelta, price, newSize, p.margin);
    }

    function liquidate(address trader) external nonReentrant {
        _accrueFunding();
        Position storage p = positions[trader];
        _settleFunding(p);
        require(!_isSafe(p), "healthy");
        (uint256 mark, ) = oracle.latestPrice();
        require(mark > 0, "bad oracle");
        uint256 markUsdc = mark / 1e2;
        int256 sizeBefore = p.size;
        int256 pnl = _pnl(sizeBefore, markUsdc, p.entryNotional);
        uint256 penalty = p.margin / 20; // 5% penalty to keeper
        uint256 toKeeper = penalty;
        p.size = 0;
        p.entryNotional = 0;
        p.margin = 0;
        p.realizedPnl += pnl;
        require(usdc.transfer(msg.sender, toKeeper), "keeper pay fail");
        emit Liquidation(trader, msg.sender, markUsdc, sizeBefore, pnl);
    }

    // --- views ---

    function maintenanceMargin(address trader) external view returns (uint256) {
        Position memory p = positions[trader];
        uint256 notional = (p.size.abs() * _markPrice()) / 1e6;
        return (notional * MAINT_MARGIN_BPS) / ONE_BPS;
    }

    function availableMargin(address trader) external view returns (int256) {
        Position memory p = positions[trader];
        int256 pnl = _pnl(p.size, _markPrice(), p.entryNotional);
        return int256(p.margin) + pnl;
    }

    // --- internal ---

    function _markPrice() internal view returns (uint256) {
        (uint256 mark, ) = oracle.latestPrice();
        return mark / 1e2; // convert 8 decimals to USDC 6 decimals
    }

    function _accrueFunding() internal {
        if (block.timestamp == lastFundingTime) return;
        uint256 elapsed = block.timestamp - lastFundingTime;
        cumulativeFundingX18 += fundingRateX18 * int256(uint256(elapsed));
        lastFundingTime = block.timestamp;
    }

    function _settleFunding(Position storage p) internal {
        int256 delta = cumulativeFundingX18 - p.cumulativeFunding;
        if (delta != 0 && p.size != 0) {
            int256 funding = (delta * p.size) / 1e18;
            if (funding > 0) {
                p.margin += uint256(funding);
            } else {
                uint256 owed = uint256(-funding);
                require(owed <= p.margin, "funding burn");
                p.margin -= owed;
            }
        }
        p.cumulativeFunding = cumulativeFundingX18;
    }

    function _isSafe(Position memory p) internal view returns (bool) {
        uint256 mark = _markPrice();
        int256 pnl = _pnl(p.size, mark, p.entryNotional);
        int256 equity = int256(p.margin) + pnl;
        if (equity <= 0) return false;
        uint256 notional = (p.size.abs() * mark) / 1e6;
        if (notional == 0) return true;
        uint256 maint = (notional * MAINT_MARGIN_BPS) / ONE_BPS;
        return uint256(equity) >= maint;
    }

    function _pnl(int256 size, uint256 price, int256 entryNotional) internal pure returns (int256) {
        // entryNotional tracks signed notional (size * avgPrice)
        int256 currentNotional = (size * int256(price)) / 1e6;
        return currentNotional - entryNotional;
    }

    function _realizedPnl(int256 oldSize, int256 sizeDelta, uint256 price, int256 entryNotional)
        internal
        pure
        returns (int256)
    {
        if (oldSize == 0) return 0;
        int256 avgEntry = entryNotional / oldSize; // signed

        // close long with sell
        if (oldSize > 0 && sizeDelta < 0) {
            int256 closed = sizeDelta < -oldSize ? -oldSize : sizeDelta; // negative number
            int256 priceDiff = int256(price) - avgEntry;
            return (-closed * priceDiff) / 1e6;
        }

        // close short with buy
        if (oldSize < 0 && sizeDelta > 0) {
            int256 closed = sizeDelta > -oldSize ? -oldSize : sizeDelta; // positive number
            int256 priceDiff = avgEntry - int256(price);
            return (closed * priceDiff) / 1e6;
        }
        return 0;
    }

    function _nextEntryNotional(int256 oldSize, int256 sizeDelta, uint256 price, int256 entryNotional)
        internal
        pure
        returns (int256)
    {
        int256 newSize = oldSize + sizeDelta;
        if (newSize == 0) return 0;

        // adding to same direction preserves VWAP
        if ((oldSize >= 0 && newSize >= 0) || (oldSize <= 0 && newSize <= 0)) {
            return entryNotional + (sizeDelta * int256(price)) / 1e6;
        }

        // direction flip: restart entry at current price
        return (newSize * int256(price)) / 1e6;
    }
}

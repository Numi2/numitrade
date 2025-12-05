// SPDX-License-Identifier: MIT
pragma solidity ^0.8.23;

import {ICollateralVault} from "./interfaces/ICollateralVault.sol";
import {IOracleRegistry} from "./interfaces/IOracleRegistry.sol";
import {IMatcherRegistry} from "./interfaces/IMatcherRegistry.sol";
import {MathLib} from "./libraries/MathLib.sol";

contract PerpMarket {
    using MathLib for int256;

    struct Position {
        int256 size; // base amount in 1e6
        int256 entryFundingIndex; // cumulative index at entry
        uint256 entryPriceX18;
    }

    bytes32 public immutable symbol; // e.g., keccak256("ZEC-USDC-PERP")
    ICollateralVault public immutable vault;
    IOracleRegistry public immutable oracle;
    IMatcherRegistry public immutable matchers;

    address public owner;
    address public fundingUpdater;

    uint256 public maxLeverage = 500; // 500x default, configurable
    uint256 public maintenanceBps = 750; // 7.5%
    uint256 public makerFeeBps = 2;
    uint256 public takerFeeBps = 6;
    uint256 public liquidationBps = 50; // 0.50%
    uint256 public maxSlippageBps = 150; // per-trade upper bound
    uint256 public maxOracleAge = 60; // seconds

    int256 public fundingIndexX18;
    mapping(address => Position) public positions;
    uint256 public protocolFees;

    event Trade(address indexed trader, int256 sizeDelta, uint256 priceX18, uint256 fee, int256 newSize);
    event FundingUpdated(int256 newIndexX18, int256 rateX18);
    event Liquidation(address indexed trader, uint256 priceX18, uint256 penalty, int256 equityAfter);
    event ParamsUpdated(uint256 maxLeverage, uint256 maintenanceBps, uint256 makerFeeBps, uint256 takerFeeBps, uint256 liquidationBps, uint256 maxSlippageBps, uint256 maxOracleAge);
    event OwnerUpdated(address indexed newOwner);
    event FundingUpdaterUpdated(address indexed newUpdater);

    modifier onlyOwner() {
        require(msg.sender == owner, "not owner");
        _;
    }

    modifier onlyMatcher() {
        require(matchers.isMatcher(msg.sender), "not matcher");
        _;
    }

    modifier onlyFundingUpdater() {
        require(msg.sender == fundingUpdater, "not funding updater");
        _;
    }

    constructor(
        bytes32 symbol_,
        address vault_,
        address oracle_,
        address matcherRegistry_
    ) {
        symbol = symbol_;
        vault = ICollateralVault(vault_);
        oracle = IOracleRegistry(oracle_);
        matchers = IMatcherRegistry(matcherRegistry_);
        owner = msg.sender;
        fundingUpdater = msg.sender;
    }

    // --- Admin ---
    function setOwner(address newOwner) external onlyOwner {
        require(newOwner != address(0), "zero owner");
        owner = newOwner;
        emit OwnerUpdated(newOwner);
    }

    function setFundingUpdater(address newUpdater) external onlyOwner {
        require(newUpdater != address(0), "zero updater");
        fundingUpdater = newUpdater;
        emit FundingUpdaterUpdated(newUpdater);
    }

    function setParams(
        uint256 maxLeverage_,
        uint256 maintenanceBps_,
        uint256 makerFeeBps_,
        uint256 takerFeeBps_,
        uint256 liquidationBps_,
        uint256 maxSlippageBps_,
        uint256 maxOracleAge_
    ) external onlyOwner {
        require(maxLeverage_ > 0, "maxLev=0");
        require(maintenanceBps_ > 0, "maintenance=0");
        require(maxSlippageBps_ > 0, "slippage=0");
        maxLeverage = maxLeverage_;
        maintenanceBps = maintenanceBps_;
        makerFeeBps = makerFeeBps_;
        takerFeeBps = takerFeeBps_;
        liquidationBps = liquidationBps_;
        maxSlippageBps = maxSlippageBps_;
        maxOracleAge = maxOracleAge_;
        emit ParamsUpdated(maxLeverage_, maintenanceBps_, makerFeeBps_, takerFeeBps_, liquidationBps_, maxSlippageBps_, maxOracleAge_);
    }

    // --- Core actions ---
    function trade(
        address trader,
        int256 sizeDelta,
        uint256 priceX18,
        uint256 userMaxSlippageBps,
        bool isMaker
    ) external onlyMatcher returns (int256 realizedPnl, int256 feePaid, int256 fundingPayment) {
        require(sizeDelta != 0, "sizeDelta=0");
        IOracleRegistry.Price memory mark = oracle.getPrice(symbol);
        require(oracle.isFresh(symbol, maxOracleAge), "stale price");
        uint256 slip = userMaxSlippageBps == 0 ? maxSlippageBps : userMaxSlippageBps;
        require(slip <= maxSlippageBps, "slip too wide");
        uint256 maxDeviation = (mark.priceX18 * slip) / 1e4;
        require(priceX18 >= mark.priceX18 - maxDeviation && priceX18 <= mark.priceX18 + maxDeviation, "slippage");

        Position storage pos = positions[trader];
        fundingPayment = _applyFunding(trader, pos); // already applies funding to vault

        realizedPnl = _realizePnl(pos, sizeDelta, priceX18);
        uint256 tradeNotional = _notional(sizeDelta, priceX18);
        uint256 feeBps = isMaker ? makerFeeBps : takerFeeBps;
        feePaid = int256((tradeNotional * feeBps) / 1e4);

        vault.applyPnl(trader, realizedPnl - feePaid, true);
        protocolFees += uint256(feePaid);

        _checkRisk(trader, pos, mark.priceX18);

        emit Trade(trader, sizeDelta, priceX18, uint256(feePaid), pos.size);
    }

    function pushFundingRate(int256 rateX18) external onlyFundingUpdater {
        fundingIndexX18 += rateX18;
        emit FundingUpdated(fundingIndexX18, rateX18);
    }

    function liquidate(address trader) external {
        Position storage pos = positions[trader];
        require(pos.size != 0, "no position");
        IOracleRegistry.Price memory mark = oracle.getPrice(symbol);
        require(oracle.isFresh(symbol, maxOracleAge), "stale price");

        int256 fundingPayment = _applyFunding(trader, pos);
        if (fundingPayment != 0) {
            // funding already applied via vault in _applyFunding
        }

        int256 unrealized = _unrealizedPnl(pos, mark.priceX18);
        int256 equity = vault.marginBalance(trader) + unrealized;
        uint256 notional = _notional(pos.size, mark.priceX18);
        uint256 maintenanceReq = (notional * maintenanceBps) / 1e4;
        require(equity < int256(maintenanceReq), "healthy");

        // Close at mark
        vault.applyPnl(trader, unrealized, true);

        // penalty and reward
        uint256 penalty = (notional * liquidationBps) / 1e4;
        uint256 reward = penalty / 2;
        if (penalty > 0) {
            if (penalty > reward) {
                uint256 toVault = penalty - reward;
                vault.applyPnl(trader, -int256(toVault), true);
            }
            if (reward > 0) {
                vault.payOut(trader, msg.sender, reward);
            }
        }

        pos.size = 0;
        pos.entryPriceX18 = 0;
        pos.entryFundingIndex = fundingIndexX18;

        int256 equityAfter = vault.marginBalance(trader);
        emit Liquidation(trader, mark.priceX18, penalty, equityAfter);
    }

    // --- Views ---
    function unrealizedPnl(address trader) external view returns (int256) {
        Position storage pos = positions[trader];
        if (pos.size == 0) return 0;
        IOracleRegistry.Price memory mark = oracle.getPrice(symbol);
        return _unrealizedPnl(pos, mark.priceX18);
    }

    // --- Internals ---
    function _applyFunding(address trader, Position storage pos) internal returns (int256 fundingPayment) {
        if (pos.size == 0) {
            pos.entryFundingIndex = fundingIndexX18;
            return 0;
        }
        int256 delta = fundingIndexX18 - pos.entryFundingIndex;
        if (delta == 0) {
            return 0;
        }
        fundingPayment = (pos.size * delta) / 1e18;
        pos.entryFundingIndex = fundingIndexX18;
        if (fundingPayment != 0) {
            vault.applyPnl(trader, fundingPayment, false);
        }
    }

    function _realizePnl(Position storage pos, int256 sizeDelta, uint256 priceX18) internal returns (int256 realized) {
        int256 sizeBefore = pos.size;
        if (sizeBefore == 0) {
            pos.size = sizeDelta;
            pos.entryPriceX18 = priceX18;
            pos.entryFundingIndex = fundingIndexX18;
            return 0;
        }

        bool sameDirection = (sizeBefore > 0 && sizeDelta > 0) || (sizeBefore < 0 && sizeDelta < 0);
        if (sameDirection) {
            int256 newSize = sizeBefore + sizeDelta;
            uint256 weighted = (MathLib.abs(sizeBefore) * pos.entryPriceX18 + MathLib.abs(sizeDelta) * priceX18) / MathLib.abs(newSize);
            pos.size = newSize;
            pos.entryPriceX18 = weighted;
            return 0;
        }

        uint256 closing = MathLib.min(MathLib.abs(sizeBefore), MathLib.abs(sizeDelta));
        int256 pnlPerUnit = sizeBefore > 0 ? int256(priceX18) - int256(pos.entryPriceX18) : int256(pos.entryPriceX18) - int256(priceX18);
        realized = (int256(closing) * pnlPerUnit) / 1e18;

        int256 newSizeAfter = sizeBefore + sizeDelta;
        if (newSizeAfter == 0) {
            pos.size = 0;
            pos.entryPriceX18 = 0;
        } else {
            pos.size = newSizeAfter;
            pos.entryPriceX18 = priceX18; // flip or reduce past zero sets new entry
        }
        return realized;
    }

    function _unrealizedPnl(Position storage pos, uint256 markPriceX18) internal view returns (int256) {
        if (pos.size == 0) return 0;
        int256 priceDelta = int256(markPriceX18) - int256(pos.entryPriceX18);
        return (pos.size * priceDelta) / 1e18;
    }

    function _notional(int256 size, uint256 priceX18) internal pure returns (uint256) {
        if (size == 0) return 0;
        return (MathLib.abs(size) * priceX18) / 1e18;
    }

    function _checkRisk(address trader, Position storage pos, uint256 markPriceX18) internal view {
        int256 equity = vault.marginBalance(trader) + _unrealizedPnl(pos, markPriceX18);
        uint256 notional = _notional(pos.size, markPriceX18);
        if (notional == 0) return;
        require(equity > 0, "equity<0");
        require(notional <= uint256(equity) * maxLeverage, "max leverage");
        uint256 maintenanceReq = (notional * maintenanceBps) / 1e4;
        require(equity >= int256(maintenanceReq), "maintenance");
    }
}

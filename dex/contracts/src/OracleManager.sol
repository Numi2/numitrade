// SPDX-License-Identifier: MIT
pragma solidity ^0.8.23;

import "../lib/openzeppelin-contracts/contracts/access/Ownable.sol";
import "../lib/openzeppelin-contracts/contracts/security/ReentrancyGuard.sol";
import "./interfaces/IPriceOracle.sol";

/// @notice Registry and adapter for oracle feeds per underlying symbol.
/// Prices are expected to have 8 decimals (e.g., 123.45678901 USD -> 12345678901).
contract OracleManager is Ownable, ReentrancyGuard {
    struct OracleConfig {
        IPriceOracle oracle;
        uint256 maxStaleness; // seconds
        bool exists;
    }

    mapping(bytes32 => OracleConfig) public oracles; // underlying key => config
    uint256 public defaultMaxStaleness = 1 hours;

    event OracleUpdated(bytes32 indexed underlying, address indexed oracle, uint256 maxStaleness);
    event DefaultMaxStalenessUpdated(uint256 newValue);

    /// @notice Set the oracle address and optional staleness override for a symbol key.
    function setOracleForSymbol(string calldata symbol, address oracle, uint256 maxStaleness) external onlyOwner {
        bytes32 key = bytes32(uint256(uint96(uint256(keccak256(abi.encodePacked(symbol))))));
        _setOracle(key, oracle, maxStaleness);
    }

    function setOracle(bytes32 underlying, address oracle, uint256 maxStaleness) external onlyOwner {
        _setOracle(underlying, oracle, maxStaleness);
    }

    function setDefaultMaxStaleness(uint256 newValue) external onlyOwner {
        defaultMaxStaleness = newValue;
        emit DefaultMaxStalenessUpdated(newValue);
    }

    function getPrice(bytes32 underlying) external view returns (uint256 priceX8, uint256 timestamp) {
        OracleConfig memory cfg = oracles[underlying];
        require(cfg.exists, "OracleManager: unknown underlying");
        (priceX8, timestamp) = cfg.oracle.getPrice(underlying);
    }

    function getPriceStrict(bytes32 underlying) external view returns (uint256 priceX8) {
        OracleConfig memory cfg = oracles[underlying];
        require(cfg.exists, "OracleManager: unknown underlying");
        (priceX8, uint256 ts) = cfg.oracle.getPrice(underlying);
        uint256 staleness = cfg.maxStaleness == 0 ? defaultMaxStaleness : cfg.maxStaleness;
        require(block.timestamp - ts <= staleness, "OracleManager: stale price");
        require(priceX8 > 0, "OracleManager: zero price");
    }

    function _setOracle(bytes32 underlying, address oracle, uint256 maxStaleness) internal {
        require(oracle != address(0), "OracleManager: invalid oracle");
        oracles[underlying] = OracleConfig({oracle: IPriceOracle(oracle), maxStaleness: maxStaleness, exists: true});
        emit OracleUpdated(underlying, oracle, maxStaleness);
    }
}


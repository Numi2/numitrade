// SPDX-License-Identifier: MIT
pragma solidity ^0.8.20;

/// @notice Unified price oracle interface returning price with 8 decimals and last update timestamp.
interface IPriceOracle {
    function getPrice(bytes32 underlying) external view returns (uint256 priceX8, uint256 timestamp);
}


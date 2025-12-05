// SPDX-License-Identifier: MIT
pragma solidity ^0.8.23;

interface IOracleRegistry {
    struct Price {
        uint256 priceX18;
        uint256 timestamp;
    }

    function getPrice(bytes32 symbol) external view returns (Price memory);
    function isFresh(bytes32 symbol, uint256 maxAge) external view returns (bool);
}

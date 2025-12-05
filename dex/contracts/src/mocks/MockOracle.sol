// SPDX-License-Identifier: MIT
pragma solidity ^0.8.20;

import "../interfaces/IPriceOracle.sol";

contract MockOracle is IPriceOracle {
    mapping(bytes32 => uint256) public prices;
    mapping(bytes32 => uint256) public timestamps;

    function setPrice(bytes32 underlying, uint256 priceX8, uint256 timestamp) external {
        prices[underlying] = priceX8;
        timestamps[underlying] = timestamp;
    }

    function getPrice(bytes32 underlying) external view returns (uint256 priceX8, uint256 timestamp) {
        priceX8 = prices[underlying];
        timestamp = timestamps[underlying];
    }
}


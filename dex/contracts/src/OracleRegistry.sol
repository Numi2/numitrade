// SPDX-License-Identifier: MIT
pragma solidity ^0.8.23;

import {IOracleRegistry} from "./interfaces/IOracleRegistry.sol";

contract OracleRegistry is IOracleRegistry {
    address public owner;
    mapping(bytes32 => Price) public prices;
    mapping(bytes32 => uint256) public maxAgeBySymbol;

    event OracleUpdated(bytes32 indexed symbol, uint256 priceX18, uint256 timestamp);
    event MaxAgeUpdated(bytes32 indexed symbol, uint256 maxAge);
    event OwnerUpdated(address indexed newOwner);

    modifier onlyOwner() {
        require(msg.sender == owner, "not owner");
        _;
    }

    constructor() {
        owner = msg.sender;
    }

    function setOwner(address newOwner) external onlyOwner {
        require(newOwner != address(0), "zero owner");
        owner = newOwner;
        emit OwnerUpdated(newOwner);
    }

    function setPrice(bytes32 symbol, uint256 priceX18, uint256 timestamp) external onlyOwner {
        require(priceX18 > 0, "price=0");
        require(timestamp <= block.timestamp + 5 minutes, "timestamp future");
        prices[symbol] = Price({priceX18: priceX18, timestamp: timestamp});
        emit OracleUpdated(symbol, priceX18, timestamp);
    }

    function setMaxAge(bytes32 symbol, uint256 maxAge) external onlyOwner {
        require(maxAge > 0, "maxAge=0");
        maxAgeBySymbol[symbol] = maxAge;
        emit MaxAgeUpdated(symbol, maxAge);
    }

    function getPrice(bytes32 symbol) external view override returns (Price memory) {
        return prices[symbol];
    }

    function isFresh(bytes32 symbol, uint256 maxAge) public view override returns (bool) {
        Price memory p = prices[symbol];
        if (p.priceX18 == 0) return false;
        uint256 freshness = maxAge > 0 ? maxAge : maxAgeBySymbol[symbol];
        if (freshness == 0) return true;
        return p.timestamp + freshness >= block.timestamp;
    }
}

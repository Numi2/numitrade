// SPDX-License-Identifier: MIT
pragma solidity ^0.8.23;

import {IMatcherRegistry} from "./interfaces/IMatcherRegistry.sol";

contract MatcherRegistry is IMatcherRegistry {
    address public owner;
    mapping(address => bool) public override isMatcher;

    event MatcherUpdated(address indexed matcher, bool allowed);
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

    function setMatcher(address matcher, bool allowed) external onlyOwner {
        isMatcher[matcher] = allowed;
        emit MatcherUpdated(matcher, allowed);
    }
}

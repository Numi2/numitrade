// SPDX-License-Identifier: MIT
pragma solidity ^0.8.23;

interface IMatcherRegistry {
    function isMatcher(address caller) external view returns (bool);
}

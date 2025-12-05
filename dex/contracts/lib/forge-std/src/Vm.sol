// SPDX-License-Identifier: MIT
pragma solidity ^0.8.20;

// Minimal cheatcode interface required for tests. The address is supplied by Foundry at runtime.
interface Vm {
    // Time
    function warp(uint256) external;

    // Pranks
    function prank(address) external;
    function startPrank(address) external;
    function startPrank(address, address) external;
    function stopPrank() external;

    // ETH / token balance
    function deal(address who, uint256 newBalance) external;

    // Expectation helpers
    function expectRevert() external;
    function expectRevert(bytes calldata) external;
    function expectEmit(bool, bool, bool, bool) external;

    // Labels to ease debugging
    function label(address, string calldata) external;

    // Signing
    function sign(uint256 privateKey, bytes32 digest) external returns (uint8, bytes32, bytes32);
}


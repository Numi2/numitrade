// SPDX-License-Identifier: MIT
pragma solidity ^0.8.20;

import "./Vm.sol";

contract Test {
    // forge-std uses this magic address; Foundry patches it during test execution.
    Vm internal constant vm = Vm(address(uint160(uint256(keccak256("hevm cheat code")))));

    event log(string message);
    event log_address(address value);
    event log_bytes(bytes value);
    event log_bytes32(bytes32 value);
    event log_int(int256 value);
    event log_uint(uint256 value);
    event log_bool(bool value);

    function fail() internal pure {
        require(false, "Test failed");
    }

    function assertTrue(bool condition, string memory message) internal pure {
        require(condition, message);
    }

    function assertTrue(bool condition) internal pure {
        require(condition, "assertTrue failed");
    }

    function assertEq(uint256 a, uint256 b, string memory message) internal pure {
        require(a == b, message);
    }

    function assertEq(uint256 a, uint256 b) internal pure {
        require(a == b, "assertEq(uint,uint) failed");
    }

    function assertEq(int256 a, int256 b) internal pure {
        require(a == b, "assertEq(int,int) failed");
    }

    function assertEq(address a, address b) internal pure {
        require(a == b, "assertEq(address,address) failed");
    }

    function assertEq(bool a, bool b) internal pure {
        require(a == b, "assertEq(bool,bool) failed");
    }

    function assertGt(uint256 a, uint256 b, string memory message) internal pure {
        require(a > b, message);
    }

    function assertGe(uint256 a, uint256 b, string memory message) internal pure {
        require(a >= b, message);
    }

    function assertApproxEqAbs(uint256 a, uint256 b, uint256 maxDelta, string memory message) internal pure {
        uint256 diff = a > b ? a - b : b - a;
        require(diff <= maxDelta, message);
    }
}


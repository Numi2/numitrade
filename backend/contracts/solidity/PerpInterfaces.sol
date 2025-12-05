// SPDX-License-Identifier: MIT
pragma solidity ^0.8.24;

/// @notice Minimal ERC20 interface used for margin accounting.
interface IERC20 {
    function transfer(address to, uint256 amount) external returns (bool);
    function transferFrom(address from, address to, uint256 amount) external returns (bool);
    function balanceOf(address account) external view returns (uint256);
    function decimals() external view returns (uint8);
}

/// @notice External price oracle used for mark/validation.
interface IPriceOracle {
    /// @dev returns price with 8 decimals (e.g. Chainlink style).
    function latestPrice() external view returns (uint256 price, uint256 timestamp);
}

/// @notice Off-chain matcher permissioning.
interface IMatcherRegistry {
    function isMatcher(address account) external view returns (bool);
}

/// @notice Simple math helpers.
library PerpMath {
    function abs(int256 x) internal pure returns (uint256) {
        return uint256(x >= 0 ? x : -x);
    }
}

/// @notice Small reentrancy guard.
abstract contract ReentrancyGuard {
    uint256 private locked = 1;
    modifier nonReentrant() {
        require(locked == 1, "reentrancy");
        locked = 2;
        _;
        locked = 1;
    }
}

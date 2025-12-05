// SPDX-License-Identifier: MIT
pragma solidity ^0.8.23;

interface ICollateralVault {
    function asset() external view returns (address);
    function marginBalance(address trader) external view returns (int256);
    function realizedPnl(address trader) external view returns (int256);
    function applyPnl(address trader, int256 amount, bool realize) external;
    function payOut(address trader, address to, uint256 amount) external;
}

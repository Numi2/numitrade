// SPDX-License-Identifier: MIT
pragma solidity ^0.8.23;

import {IERC20} from "./interfaces/IERC20.sol";
import {ICollateralVault} from "./interfaces/ICollateralVault.sol";
import {MathLib} from "./libraries/MathLib.sol";

contract CollateralVault is ICollateralVault {
    using MathLib for int256;

    IERC20 public immutable token;
    address public owner;
    mapping(address => bool) public isMarket;
    mapping(address => int256) public override marginBalance;
    mapping(address => int256) public override realizedPnl;

    event Deposit(address indexed trader, uint256 amount);
    event Withdraw(address indexed trader, address indexed to, uint256 amount);
    event MarketUpdated(address indexed market, bool allowed);
    event VaultTransfer(address indexed trader, address indexed market, int256 amount, bool realized);
    event LiquidationPayout(address indexed trader, address indexed to, uint256 amount);
    event OwnerUpdated(address indexed newOwner);

    modifier onlyOwner() {
        require(msg.sender == owner, "not owner");
        _;
    }

    modifier onlyMarket() {
        require(isMarket[msg.sender], "not market");
        _;
    }

    constructor(address asset_) {
        token = IERC20(asset_);
        owner = msg.sender;
    }

    function asset() external view returns (address) {
        return address(token);
    }

    function setOwner(address newOwner) external onlyOwner {
        require(newOwner != address(0), "zero owner");
        owner = newOwner;
        emit OwnerUpdated(newOwner);
    }

    function setMarket(address market, bool allowed) external onlyOwner {
        isMarket[market] = allowed;
        emit MarketUpdated(market, allowed);
    }

    function deposit(uint256 amount) external {
        require(amount > 0, "amount=0");
        require(token.transferFrom(msg.sender, address(this), amount), "transferFrom failed");
        marginBalance[msg.sender] += int256(amount);
        emit Deposit(msg.sender, amount);
    }

    function withdraw(uint256 amount, address to) external {
        require(amount > 0, "amount=0");
        require(to != address(0), "zero to");
        require(marginBalance[msg.sender] >= int256(amount), "insufficient margin");
        marginBalance[msg.sender] -= int256(amount);
        require(token.transfer(to, amount), "transfer failed");
        emit Withdraw(msg.sender, to, amount);
    }

    function applyPnl(address trader, int256 amount, bool realize) external override onlyMarket {
        marginBalance[trader] += amount;
        if (realize) {
            realizedPnl[trader] += amount;
        }
        emit VaultTransfer(trader, msg.sender, amount, realize);
    }

    function payOut(address trader, address to, uint256 amount) external override onlyMarket {
        require(to != address(0), "zero to");
        marginBalance[trader] -= int256(amount);
        require(token.transfer(to, amount), "transfer failed");
        emit LiquidationPayout(trader, to, amount);
    }
}

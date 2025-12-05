// SPDX-License-Identifier: MIT
pragma solidity ^0.8.23;

import {IERC20} from "./interfaces/IERC20.sol";

contract InsuranceFund {
    IERC20 public immutable usdc;
    address public owner;
    address public marginEngine;

    event OwnerUpdated(address indexed newOwner);
    event MarginEngineUpdated(address indexed newEngine);
    event Funded(address indexed from, uint256 amount);
    event Payout(address indexed to, uint256 amount);

    modifier onlyOwner() {
        require(msg.sender == owner, "not owner");
        _;
    }

    modifier onlyMarginEngine() {
        require(msg.sender == marginEngine, "not engine");
        _;
    }

    constructor(address usdc_) {
        usdc = IERC20(usdc_);
        owner = msg.sender;
    }

    function setOwner(address newOwner) external onlyOwner {
        require(newOwner != address(0), "zero owner");
        owner = newOwner;
        emit OwnerUpdated(newOwner);
    }

    function setMarginEngine(address engine) external onlyOwner {
        marginEngine = engine;
        emit MarginEngineUpdated(engine);
    }

    function fund(uint256 amount) external {
        require(amount > 0, "amount=0");
        require(usdc.transferFrom(msg.sender, address(this), amount), "transferFrom failed");
        emit Funded(msg.sender, amount);
    }

    function payout(address to, uint256 amount) external onlyMarginEngine {
        require(usdc.transfer(to, amount), "transfer failed");
        emit Payout(to, amount);
    }
}
// SPDX-License-Identifier: MIT
pragma solidity ^0.8.20;

import "../lib/openzeppelin-contracts/contracts/access/Ownable.sol";
import "../lib/openzeppelin-contracts/contracts/token/ERC20/utils/SafeERC20.sol";
import "../lib/openzeppelin-contracts/contracts/token/ERC20/IERC20.sol";

/// @notice Receives protocol fees and liquidation penalties to backstop shortfalls.
contract InsuranceFund is Ownable {
    using SafeERC20 for IERC20;

    IERC20 public immutable collateral;
    address public marginEngine;

    event MarginEngineUpdated(address indexed newEngine);
    event InsuranceWithdrawn(address indexed to, uint256 amount);
    event InsuranceProvided(address indexed to, uint256 amount);

    constructor(address _collateral) {
        require(_collateral != address(0), "InsuranceFund: collateral missing");
        collateral = IERC20(_collateral);
    }

    function setMarginEngine(address engine) external onlyOwner {
        marginEngine = engine;
        emit MarginEngineUpdated(engine);
    }

    function provideCoverage(address to, uint256 amount) external returns (uint256 provided) {
        require(msg.sender == marginEngine, "InsuranceFund: unauthorized");
        uint256 bal = collateral.balanceOf(address(this));
        provided = amount > bal ? bal : amount;
        if (provided > 0) {
            collateral.safeTransfer(to, provided);
            emit InsuranceProvided(to, provided);
        }
    }

    function withdraw(address to, uint256 amount) external onlyOwner {
        collateral.safeTransfer(to, amount);
        emit InsuranceWithdrawn(to, amount);
    }
}


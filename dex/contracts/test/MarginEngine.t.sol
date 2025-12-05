// SPDX-License-Identifier: MIT
pragma solidity ^0.8.20;

import "forge-std/Test.sol";
import "../src/MarginEngine.sol";
import "../src/OptionToken.sol";
import "../src/OracleManager.sol";
import "../src/ProductRegistry.sol";
import "../src/InsuranceFund.sol";
import "../src/libraries/OptionEncoding.sol";
import "../src/mocks/MockUSDC.sol";
import "../src/mocks/MockOracle.sol";

contract MarginEngineTest is Test {
    using OptionEncoding for OptionEncoding.OptionSeries;

    MockUSDC internal usdc;
    MockOracle internal mockOracle;
    OracleManager internal oracleManager;
    OptionToken internal optionToken;
    ProductRegistry internal registry;
    InsuranceFund internal insurance;
    MarginEngine internal engine;

    bytes32 internal underlying;
    uint256 internal optionId;
    address internal writer = address(0xA11CE);
    address internal buyer = address(0xB0B);

    function setUp() public {
        usdc = new MockUSDC();
        mockOracle = new MockOracle();
        oracleManager = new OracleManager();
        optionToken = new OptionToken("OptionsDesk", "OPT", "https://example.com/{id}.json");
        registry = new ProductRegistry(address(oracleManager), address(this), address(this));
        insurance = new InsuranceFund(address(usdc));
        engine = new MarginEngine(
            address(usdc),
            address(oracleManager),
            address(optionToken),
            address(registry),
            address(this),
            address(this),
            address(insurance)
        );

        optionToken.grantRole(optionToken.MINTER_ROLE(), address(engine));
        optionToken.grantRole(optionToken.PAUSER_ROLE(), address(this));
        insurance.setMarginEngine(address(engine));

        underlying = OptionEncoding.symbolToKey("TSLA");
        oracleManager.setOracle(underlying, address(mockOracle), 1 hours);

        uint64 expiry = uint64(block.timestamp + 7 days);
        mockOracle.setPrice(underlying, 100 * 1e8, block.timestamp);
        optionId = registry.createSeries("TSLA", expiry, uint64(100 * 1e8), true);

        // Fund accounts
        usdc.mint(writer, 2_000 * 1e6);
        usdc.mint(buyer, 500 * 1e6);
        vm.prank(writer);
        usdc.approve(address(engine), type(uint256).max);
        vm.prank(buyer);
        usdc.approve(address(engine), type(uint256).max);
    }

    function testSeriesLifecycleRedeem() public {
        vm.prank(writer);
        engine.deposit(1_000 * 1e6);

        vm.prank(writer);
        engine.writeOptions(optionId, 2, buyer);

        // Expire ITM
        vm.warp(block.timestamp + 8 days);
        mockOracle.setPrice(underlying, 150 * 1e8, block.timestamp);
        engine.settleExpiredSeries(optionId);

        vm.prank(buyer);
        engine.redeem(optionId, 2);

        // Payout = (150-100)*1e6*2 = 100e6, fee 0.25% -> 25000
        uint256 buyerBalance = usdc.balanceOf(buyer);
        assertEq(buyerBalance, 100_000_000 - 25_000, "buyer payout wrong");

        // Writer can withdraw a large portion while staying above maintenance
        vm.prank(writer);
        engine.withdraw(700 * 1e6);
        assertEq(usdc.balanceOf(writer), 700 * 1e6, "writer withdraw");
    }

    function testRejectsStaleOracleOnSettlement() public {
        vm.prank(writer);
        engine.deposit(500 * 1e6);
        vm.prank(writer);
        engine.writeOptions(optionId, 1, buyer);

        vm.warp(block.timestamp + 8 days);
        // Price timestamp is stale by >1h
        mockOracle.setPrice(underlying, 120 * 1e8, block.timestamp - 2 hours);
        vm.expectRevert();
        engine.settleExpiredSeries(optionId);
    }

    function testLiquidationPath() public {
        vm.prank(writer);
        engine.deposit(400 * 1e6);
        vm.prank(writer);
        engine.writeOptions(optionId, 5, buyer);

        // Price moon -> shorts underwater
        mockOracle.setPrice(underlying, 400 * 1e8, block.timestamp + 1);
        vm.warp(block.timestamp + 1 hours);

        // Account should be liquidatable
        vm.prank(address(0xDEAD));
        engine.liquidate(writer);

        // Positions cleared and collateral reduced to zero or near-zero
        (int256 equity,) = engine.getAccountEquity(writer);
        assertTrue(equity >= 0, "equity should not be negative after liquidation");
    }
}


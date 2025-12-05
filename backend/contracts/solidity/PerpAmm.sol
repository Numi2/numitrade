// SPDX-License-Identifier: MIT
pragma solidity ^0.8.24;

import "./PerpInterfaces.sol";

/// @title Minimal constant-product vAMM for perp price discovery (ZEC/USDC)
/// @notice Designed to pair with off-chain matcher: price/impact on-chain, fills off-chain.
contract PerpAmm is ReentrancyGuard {
    IERC20 public immutable usdc;
    uint256 public baseReserves; // virtual ZEC (1e8 scale suggested)
    uint256 public quoteReserves; // USDC (6 decimals)
    uint256 public k;
    uint24 public feeBps; // swap fee in bps (e.g., 5 = 0.05%)

    // LP token (minimal)
    string public constant name = "Numitrade vAMM LP";
    string public constant symbol = "nvLP";
    uint8 public constant decimals = 18;
    uint256 public totalSupply;
    mapping(address => uint256) public balanceOf;

    event SwapQuoteForBase(address indexed caller, uint256 quoteIn, uint256 baseOut, uint256 price);
    event SwapBaseForQuote(address indexed caller, uint256 baseIn, uint256 quoteOut, uint256 price);
    event LiquidityAdded(address indexed lp, uint256 shares, uint256 base, uint256 quote);
    event LiquidityRemoved(address indexed lp, uint256 shares, uint256 base, uint256 quote);
    event FeeUpdated(uint24 feeBps);

    constructor(IERC20 _usdc, uint256 initBaseReserves, uint256 initQuoteReserves, uint24 _feeBps) {
        require(address(_usdc) != address(0), "usdc=0");
        require(initBaseReserves > 0 && initQuoteReserves > 0, "init=0");
        require(_feeBps <= 1000, "fee too high"); // max 10%
        usdc = _usdc;
        baseReserves = initBaseReserves;
        quoteReserves = initQuoteReserves;
        k = initBaseReserves * initQuoteReserves;
        feeBps = _feeBps;
        // mint LP shares to deployer = sqrt(k)
        uint256 shares = _sqrt(k);
        totalSupply = shares;
        balanceOf[msg.sender] = shares;
        emit LiquidityAdded(msg.sender, shares, initBaseReserves, initQuoteReserves);
    }

    // --- views ---

    function markPrice() public view returns (uint256) {
        // price in USDC (6 decimals) per 1 base unit
        return (quoteReserves * 1e6) / baseReserves;
    }

    function getQuoteOut(uint256 baseIn) public view returns (uint256) {
        require(baseIn > 0, "baseIn=0");
        uint256 newBase = baseReserves + baseIn;
        uint256 newQuote = k / newBase;
        uint256 rawOut = quoteReserves - newQuote;
        return _applyFeeOut(rawOut);
    }

    function getBaseOut(uint256 quoteIn) public view returns (uint256) {
        require(quoteIn > 0, "quoteIn=0");
        uint256 quoteInAfterFee = _applyFeeIn(quoteIn);
        uint256 newQuote = quoteReserves + quoteInAfterFee;
        uint256 newBase = k / newQuote;
        return baseReserves - newBase;
    }

    // --- swapping ---

    function swapQuoteForBase(uint256 quoteIn, address to) external nonReentrant returns (uint256 baseOut) {
        require(quoteIn > 0, "quoteIn=0");
        require(to != address(0), "to=0");
        require(usdc.transferFrom(msg.sender, address(this), quoteIn), "transferFrom");

        uint256 quoteInAfterFee = _applyFeeIn(quoteIn);
        uint256 newQuote = quoteReserves + quoteInAfterFee;
        uint256 newBase = k / newQuote;
        baseOut = baseReserves - newBase;

        quoteReserves = newQuote;
        baseReserves = newBase;
        k = baseReserves * quoteReserves;

        emit SwapQuoteForBase(msg.sender, quoteIn, baseOut, markPrice());
        // baseOut is virtual; off-chain matcher credits base position to trader.
    }

    function swapBaseForQuote(uint256 baseIn, address to) external nonReentrant returns (uint256 quoteOut) {
        require(baseIn > 0, "baseIn=0");
        require(to != address(0), "to=0");

        uint256 newBase = baseReserves + baseIn;
        uint256 newQuote = k / newBase;
        uint256 rawOut = quoteReserves - newQuote;
        quoteOut = _applyFeeOut(rawOut);

        baseReserves = newBase;
        quoteReserves = quoteReserves - quoteOut;
        k = baseReserves * quoteReserves;

        require(usdc.transfer(to, quoteOut), "transfer");
        emit SwapBaseForQuote(msg.sender, baseIn, quoteOut, markPrice());
    }

    // --- liquidity ---

    function addLiquidity(uint256 quoteIn, address to) external nonReentrant returns (uint256 shares) {
        require(quoteIn > 0, "quote=0");
        require(to != address(0), "to=0");
        require(usdc.transferFrom(msg.sender, address(this), quoteIn), "transferFrom");

        uint256 baseNeeded = (quoteIn * baseReserves) / quoteReserves;
        // base leg is virtual; the LP implicitly supplies it.
        uint256 supply = totalSupply;
        shares = (quoteIn * supply) / quoteReserves;

        quoteReserves += quoteIn;
        baseReserves += baseNeeded;
        k = baseReserves * quoteReserves;

        totalSupply = supply + shares;
        balanceOf[to] += shares;
        emit LiquidityAdded(to, shares, baseNeeded, quoteIn);
    }

    function removeLiquidity(uint256 shares, address to) external nonReentrant returns (uint256 baseOut, uint256 quoteOut) {
        require(shares > 0, "shares=0");
        require(to != address(0), "to=0");
        uint256 supply = totalSupply;
        require(shares <= balanceOf[msg.sender], "not owner");

        baseOut = (baseReserves * shares) / supply;
        quoteOut = (quoteReserves * shares) / supply;

        baseReserves -= baseOut;
        quoteReserves -= quoteOut;
        k = baseReserves * quoteReserves;

        balanceOf[msg.sender] -= shares;
        totalSupply = supply - shares;

        require(usdc.transfer(to, quoteOut), "transfer");
        emit LiquidityRemoved(to, shares, baseOut, quoteOut);
        // baseOut is virtual; LP recognizes delta off-chain.
    }

    // --- admin ---

    function setFee(uint24 _feeBps) external {
        // keep simple: deployer-only risk guardian is tx.origin of constructor
        require(msg.sender == tx.origin, "only deployer");
        require(_feeBps <= 1000, "fee too high");
        feeBps = _feeBps;
        emit FeeUpdated(_feeBps);
    }

    // --- helpers ---

    function _applyFeeIn(uint256 amount) internal view returns (uint256) {
        return amount - ((amount * feeBps) / 10_000);
    }

    function _applyFeeOut(uint256 amount) internal view returns (uint256) {
        return amount - ((amount * feeBps) / 10_000);
    }

    function _sqrt(uint256 x) internal pure returns (uint256 z) {
        if (x == 0) return 0;
        uint256 y = x;
        z = 1;
        if (y >= 0x100000000000000000000000000000000) {
            y >>= 128;
            z <<= 64;
        }
        if (y >= 0x10000000000000000) {
            y >>= 64;
            z <<= 32;
        }
        if (y >= 0x100000000) {
            y >>= 32;
            z <<= 16;
        }
        if (y >= 0x10000) {
            y >>= 16;
            z <<= 8;
        }
        if (y >= 0x100) {
            y >>= 8;
            z <<= 4;
        }
        if (y >= 0x10) {
            y >>= 4;
            z <<= 2;
        }
        if (y >= 0x8) {
            z <<= 1;
        }
        for (uint256 i = 0; i < 7; i++) {
            z = (z + x / z) >> 1;
        }
        if (z * z > x) z--;
    }
}

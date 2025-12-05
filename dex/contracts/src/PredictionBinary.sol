// SPDX-License-Identifier: MIT
pragma solidity ^0.8.23;

import {IERC20} from "./interfaces/IERC20.sol";
import {IOracleRegistry} from "./interfaces/IOracleRegistry.sol";

contract PredictionBinary {
    IERC20 public immutable usdc;
    IOracleRegistry public immutable oracle;
    address public owner;
    uint256 public feeBps = 300; // 3% protocol fee on winning pool
    address public feeRecipient;

    enum RoundStatus { Pending, Locked, Settled }

    struct Round {
        bytes32 asset;
        uint64 startTime;
        uint64 lockTime;
        uint64 expiryTime;
        uint256 totalUp;
        uint256 totalDown;
        uint256 lockPriceX18;
        uint256 settlePriceX18;
        RoundStatus status;
        bool upWins;
    }

    mapping(uint256 => Round) public rounds;
    uint256 public nextRoundId = 1;
    // user => roundId => up/down stake
    mapping(address => mapping(uint256 => uint256)) public upStake;
    mapping(address => mapping(uint256 => uint256)) public downStake;
    mapping(uint256 => bool) public roundSettledClaimable;

    // Reentrancy guard
    uint256 private unlocked = 1;
    modifier nonReentrant() {
        require(unlocked == 1, "reentrancy");
        unlocked = 2;
        _;
        unlocked = 1;
    }

    event RoundCreated(uint256 indexed roundId, bytes32 asset, uint64 start, uint64 lock, uint64 expiry);
    event BetPlaced(uint256 indexed roundId, address indexed user, bool up, uint256 amount);
    event RoundLocked(uint256 indexed roundId, uint256 lockPriceX18);
    event RoundSettled(uint256 indexed roundId, uint256 settlePriceX18, bool upWins);
    event Claimed(uint256 indexed roundId, address indexed user, uint256 payout, uint256 fee);
    event ParamsUpdated(uint256 feeBps, address feeRecipient);
    event OwnerUpdated(address indexed newOwner);

    modifier onlyOwner() {
        require(msg.sender == owner, "not owner");
        _;
    }

    constructor(address usdc_, address oracle_, address feeRecipient_) {
        usdc = IERC20(usdc_);
        oracle = IOracleRegistry(oracle_);
        owner = msg.sender;
        feeRecipient = feeRecipient_;
    }

    // --- Admin ---
    function setParams(uint256 feeBps_, address feeRecipient_) external onlyOwner {
        require(feeBps_ <= 1_000, "fee too high"); // max 10%
        require(feeRecipient_ != address(0), "zero fee recipient");
        feeBps = feeBps_;
        feeRecipient = feeRecipient_;
        emit ParamsUpdated(feeBps_, feeRecipient_);
    }

    function setOwner(address newOwner) external onlyOwner {
        require(newOwner != address(0), "zero owner");
        owner = newOwner;
        emit OwnerUpdated(newOwner);
    }

    // --- Round lifecycle ---
    function createRound(bytes32 asset, uint64 start, uint64 lock, uint64 expiry) external onlyOwner returns (uint256 roundId) {
        require(start < lock && lock < expiry, "bad times");
        require(lock > block.timestamp, "lock in past");
        roundId = nextRoundId++;
        rounds[roundId] = Round({
            asset: asset,
            startTime: start,
            lockTime: lock,
            expiryTime: expiry,
            totalUp: 0,
            totalDown: 0,
            lockPriceX18: 0,
            settlePriceX18: 0,
            status: RoundStatus.Pending,
            upWins: false
        });
        emit RoundCreated(roundId, asset, start, lock, expiry);
    }

    function bet(uint256 roundId, bool up, uint256 amount) external nonReentrant {
        Round storage r = rounds[roundId];
        require(r.lockTime != 0, "round missing");
        require(block.timestamp >= r.startTime, "not started");
        require(block.timestamp < r.lockTime, "betting closed");
        require(amount > 0, "amount=0");

        require(usdc.transferFrom(msg.sender, address(this), amount), "transferFrom failed");
        if (up) {
            r.totalUp += amount;
            upStake[msg.sender][roundId] += amount;
        } else {
            r.totalDown += amount;
            downStake[msg.sender][roundId] += amount;
        }
        emit BetPlaced(roundId, msg.sender, up, amount);
    }

    function lockRound(uint256 roundId) external onlyOwner nonReentrant {
        Round storage r = rounds[roundId];
        require(r.status == RoundStatus.Pending, "not pending");
        require(block.timestamp >= r.lockTime, "too early");
        IOracleRegistry.Price memory p = oracle.getPrice(r.asset);
        require(oracle.isFresh(r.asset, 300), "stale price"); // 5 min freshness
        r.lockPriceX18 = p.priceX18;
        r.status = RoundStatus.Locked;
        emit RoundLocked(roundId, p.priceX18);
    }

    function settleRound(uint256 roundId) external onlyOwner nonReentrant {
        Round storage r = rounds[roundId];
        require(r.status == RoundStatus.Locked, "not locked");
        require(block.timestamp >= r.expiryTime, "not expired");
        IOracleRegistry.Price memory p = oracle.getPrice(r.asset);
        require(oracle.isFresh(r.asset, 300), "stale price");
        r.settlePriceX18 = p.priceX18;
        r.status = RoundStatus.Settled;
        r.upWins = p.priceX18 >= r.lockPriceX18;
        roundSettledClaimable[roundId] = true;
        emit RoundSettled(roundId, p.priceX18, r.upWins);
    }

    function claim(uint256 roundId) external nonReentrant {
        Round storage r = rounds[roundId];
        require(roundSettledClaimable[roundId], "not claimable");
        uint256 userUp = upStake[msg.sender][roundId];
        uint256 userDown = downStake[msg.sender][roundId];
        require(userUp > 0 || userDown > 0, "no stake");

        uint256 winningPool = r.upWins ? r.totalUp : r.totalDown;
        uint256 losingPool = r.upWins ? r.totalDown : r.totalUp;
        uint256 userStake = r.upWins ? userUp : userDown;
        require(winningPool > 0, "no winners");

        // proportional payout: user stake + share of losing pool minus fee
        uint256 share = (losingPool * userStake) / winningPool;
        uint256 gross = userStake + share;
        uint256 fee = (gross * feeBps) / 10_000;
        uint256 payout = gross - fee;

        // zero out stake to prevent double claim
        if (userUp > 0) upStake[msg.sender][roundId] = 0;
        if (userDown > 0) downStake[msg.sender][roundId] = 0;

        if (fee > 0) {
            require(usdc.transfer(feeRecipient, fee), "fee transfer failed");
        }
        require(usdc.transfer(msg.sender, payout), "payout transfer failed");

        emit Claimed(roundId, msg.sender, payout, fee);
    }
}

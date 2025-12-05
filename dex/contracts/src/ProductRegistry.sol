// SPDX-License-Identifier: MIT
pragma solidity ^0.8.23;

import {OptionEncoding} from "./libraries/OptionEncoding.sol";
import {OracleManager} from "./OracleManager.sol";

/// @notice Registry for option series with basic risk gating.
contract ProductRegistry {
    using OptionEncoding for OptionEncoding.OptionSeries;

    OracleManager public immutable oracle;
    address public owner;

    // Risk bounds
    uint64 public minStrike; // 8 decimals
    uint64 public maxStrike; // 8 decimals

    mapping(uint256 => OptionEncoding.OptionSeries) public series;
    uint256[] public allSeries;
    mapping(bytes32 => uint256[]) public seriesByUnderlying;

    event OwnerUpdated(address indexed newOwner);
    event SeriesCreated(uint256 indexed id, bytes32 indexed underlying, uint64 expiry, uint64 strike, bool isCall);
    event StrikeBoundsUpdated(uint64 minStrike, uint64 maxStrike);

    modifier onlyOwner() {
        require(msg.sender == owner, "not owner");
        _;
    }

    constructor(address oracle_) {
        oracle = OracleManager(oracle_);
        owner = msg.sender;
        minStrike = 1; // non-zero
        maxStrike = type(uint64).max;
    }

    function setOwner(address newOwner) external onlyOwner {
        require(newOwner != address(0), "zero owner");
        owner = newOwner;
        emit OwnerUpdated(newOwner);
    }

    function setStrikeBounds(uint64 minStrike_, uint64 maxStrike_) external onlyOwner {
        require(minStrike_ > 0 && maxStrike_ > minStrike_, "bad bounds");
        minStrike = minStrike_;
        maxStrike = maxStrike_;
        emit StrikeBoundsUpdated(minStrike_, maxStrike_);
    }

    function createSeries(bytes32 symbol, uint64 expiry, uint64 strike, bool isCall) external onlyOwner returns (uint256 id) {
        require(expiry > block.timestamp, "expiry past");
        require(strike >= minStrike && strike <= maxStrike, "strike out of bounds");

        // ensure oracle exists and fresh-ish (uses configured maxAge)
        OracleManager.Price memory p = oracle.getPrice(symbol);
        require(p.priceX8 > 0, "oracle missing");

        OptionEncoding.OptionSeries memory s = OptionEncoding.OptionSeries({
            underlying: OptionEncoding.symbolToKey(symbol),
            expiry: expiry,
            strike: strike,
            isCall: isCall
        });
        id = OptionEncoding.encode(s);
        series[id] = s;
        allSeries.push(id);
        seriesByUnderlying[s.underlying].push(id);

        emit SeriesCreated(id, s.underlying, expiry, strike, isCall);
    }

    function allSeriesIds() external view returns (uint256[] memory) {
        return allSeries;
    }

    function seriesForUnderlying(bytes32 underlyingKey) external view returns (uint256[] memory) {
        return seriesByUnderlying[underlyingKey];
    }
}
// SPDX-License-Identifier: MIT
pragma solidity ^0.8.20;

import "../lib/openzeppelin-contracts/contracts/access/AccessControl.sol";
import "./libraries/OptionEncoding.sol";
import "./OracleManager.sol";

/// @notice Registry responsible for creating and storing option series metadata.
contract ProductRegistry is AccessControl {
    using OptionEncoding for OptionEncoding.OptionSeries;

    bytes32 public constant RISK_MANAGER_ROLE = keccak256("RISK_MANAGER_ROLE");

    OracleManager public immutable oracleManager;

    uint256 public minExpiryLeadTime = 30 minutes;
    uint256 public expiryBuffer = 5 minutes;

    mapping(uint256 => OptionEncoding.OptionSeries) public series;
    mapping(uint256 => bool) public seriesExists;
    mapping(bytes32 => uint256[]) private _seriesByUnderlying;

    event SeriesCreated(uint256 indexed optionId, bytes32 indexed underlying, uint64 expiry, uint64 strike, bool isCall);
    event MinExpiryLeadTimeUpdated(uint256 newValue);
    event ExpiryBufferUpdated(uint256 newValue);

    constructor(address _oracleManager, address admin, address riskManager) {
        require(_oracleManager != address(0), "ProductRegistry: oracle missing");
        oracleManager = OracleManager(_oracleManager);
        _setupRole(DEFAULT_ADMIN_ROLE, admin);
        _setupRole(RISK_MANAGER_ROLE, riskManager);
    }

    function setMinExpiryLeadTime(uint256 newValue) external onlyRole(RISK_MANAGER_ROLE) {
        minExpiryLeadTime = newValue;
        emit MinExpiryLeadTimeUpdated(newValue);
    }

    function setExpiryBuffer(uint256 newValue) external onlyRole(RISK_MANAGER_ROLE) {
        expiryBuffer = newValue;
        emit ExpiryBufferUpdated(newValue);
    }

    function createSeries(
        string calldata symbol,
        uint64 expiry,
        uint64 strikeX8,
        bool isCall
    ) external onlyRole(RISK_MANAGER_ROLE) returns (uint256 optionId) {
        require(expiry > block.timestamp + minExpiryLeadTime, "ProductRegistry: expiry too soon");
        require(strikeX8 > 0, "ProductRegistry: invalid strike");
        bytes32 underlying = OptionEncoding.symbolToKey(symbol);
        require(_oracleExists(underlying), "ProductRegistry: oracle missing");

        OptionEncoding.OptionSeries memory s = OptionEncoding.OptionSeries({
            underlying: underlying,
            expiry: expiry,
            strike: strikeX8,
            isCall: isCall
        });

        optionId = OptionEncoding.encode(s);
        require(!seriesExists[optionId], "ProductRegistry: series exists");

        series[optionId] = s;
        seriesExists[optionId] = true;
        _seriesByUnderlying[underlying].push(optionId);

        emit SeriesCreated(optionId, underlying, expiry, strikeX8, isCall);
    }

    function getSeries(uint256 optionId) external view returns (OptionEncoding.OptionSeries memory) {
        require(seriesExists[optionId], "ProductRegistry: unknown series");
        return series[optionId];
    }

    function getSeriesForUnderlying(bytes32 underlying) external view returns (uint256[] memory) {
        return _seriesByUnderlying[underlying];
    }

    function isExpired(uint256 optionId) external view returns (bool) {
        OptionEncoding.OptionSeries memory s = series[optionId];
        return seriesExists[optionId] && block.timestamp > s.expiry + expiryBuffer;
    }

    function _oracleExists(bytes32 underlying) internal view returns (bool) {
        (bool success,) = address(oracleManager).staticcall(
            abi.encodeWithSelector(OracleManager.getPrice.selector, underlying)
        );
        return success;
    }
}


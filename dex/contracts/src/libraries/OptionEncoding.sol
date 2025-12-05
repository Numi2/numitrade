// SPDX-License-Identifier: MIT
pragma solidity ^0.8.23;

/// @notice Encoding/decoding of option series into a compact uint256 token id.
/// Layout (LSB first):
/// - [0]        : isCall flag (1 = call, 0 = put)
/// - [1..64]    : strike price with 8 decimals (uint64)
/// - [65..128]  : expiry timestamp (uint64)
/// - [129..224] : underlying key (uint96, lower 96 bits of keccak256(symbol))
/// Remaining high bits are zeroed.
/// The underlying key intentionally uses 96 bits to preserve space for strike/expiry
/// while still retaining a collision-resistant identifier for symbols.
library OptionEncoding {
    struct OptionSeries {
        bytes32 underlying; // lower 96 bits are used
        uint64 expiry;
        uint64 strike;
        bool isCall;
    }

    uint256 private constant CALL_MASK = 1;
    uint256 private constant STRIKE_SHIFT = 1;
    uint256 private constant EXPIRY_SHIFT = 65;
    uint256 private constant UNDERLYING_SHIFT = 129;
    uint256 private constant UNDERLYING_MASK = uint256(type(uint96).max);

    function encode(OptionSeries memory series) internal pure returns (uint256 optionId) {
        uint256 underlyingKey = uint256(series.underlying) & UNDERLYING_MASK;
        optionId =
            (underlyingKey << UNDERLYING_SHIFT) |
            (uint256(series.expiry) << EXPIRY_SHIFT) |
            (uint256(series.strike) << STRIKE_SHIFT) |
            (series.isCall ? CALL_MASK : 0);
    }

    function decode(uint256 optionId) internal pure returns (OptionSeries memory series) {
        series.isCall = (optionId & CALL_MASK) != 0;
        series.strike = uint64((optionId >> STRIKE_SHIFT) & type(uint64).max);
        series.expiry = uint64((optionId >> EXPIRY_SHIFT) & type(uint64).max);
        uint96 underlyingKey = uint96((optionId >> UNDERLYING_SHIFT) & UNDERLYING_MASK);
        series.underlying = bytes32(uint256(underlyingKey));
    }

    /// @notice Convert a symbol string to a 96-bit underlying key (keccak256 truncated).
    function symbolToKey(string memory symbol) internal pure returns (bytes32) {
        return bytes32(uint256(uint96(uint256(keccak256(abi.encodePacked(symbol))))));
    }
}


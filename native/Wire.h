#pragma once
#include <stdint.h>
#include <stdbool.h>
#include <stddef.h>
// A frame buffer returned by Rust. Release it once after copying the bytes.
typedef struct { uint8_t *data; size_t len; bool is_motion; } DGWireBuffer;
DGWireBuffer dg_wire_encode(const uint8_t *json, size_t len);
DGWireBuffer dg_wire_decode(const uint8_t *frame, size_t len);
void dg_wire_free(DGWireBuffer buffer);

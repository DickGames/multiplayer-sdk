// Slots refer to the order of players in the preceding street roster.
export function readMotion(data, visit, capacity = 255) {
  if (data.byteLength < 8 || data.getUint16(0) !== 0x4447 || data.getUint8(2) !== 1) return false;
  const count = data.getUint8(3);
  if (count > capacity || data.byteLength !== 8 + count * 8) return false;
  for(let offset=8;offset<data.byteLength;offset+=8) if(data.getUint8(offset)>=capacity)return false;
  const metres = (offset) =>
    (data.getUint16(offset, true) + data.getInt8(offset + 2) * 65536) / 100;
  for (let offset = 8; offset < data.byteLength; offset += 8) {
    visit(data.getUint8(offset), metres(offset + 1), metres(offset + 4), data.getUint8(offset + 7) * Math.PI / 128);
  }
  return true;
}

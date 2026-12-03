import Foundation
enum MultiplayerMotion {
  static func decode(_ data: Data, capacity: Int, visit: (Int,SIMD2<Float>,Float)->Void) -> Bool {
    let bytes = [UInt8](data)
    guard bytes.count >= 8, bytes[0] == 68, bytes[1] == 71, bytes[2] == 1,
      Int(bytes[3]) <= capacity, bytes.count == 8 + 8 * Int(bytes[3]) else { return false }
    func metres(_ i: Int) -> Float {
      let cm = Int(bytes[i]) + (Int(bytes[i+1]) << 8) + (Int(Int8(bitPattern: bytes[i+2])) << 16)
      return Float(cm) / 100
    }
    for i in stride(from: 8, to: bytes.count, by: 8) {
      let slot = Int(bytes[i])
      guard slot < capacity else { return false }
      let position = SIMD2(metres(i+1), metres(i+4))
      let yaw = Float(bytes[i+7]) * .pi / 128
      visit(slot,position,yaw)
    }
    return true
  }
}

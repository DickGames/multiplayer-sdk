import Foundation

enum MultiplayerWire {
  enum Error: Swift.Error { case invalidFrame }
  enum Frame {
    case message([String: Any])
    case motion(Data)
  }

  private static func convert(_ data: Data,
                              using convert: (UnsafePointer<UInt8>?, Int) -> DGWireBuffer) throws -> (Data, Bool) {
    let result = data.withUnsafeBytes { convert($0.bindMemory(to: UInt8.self).baseAddress, $0.count) }
    guard let bytes = result.data else { throw Error.invalidFrame }
    defer { dg_wire_free(result) }
    return (Data(bytes: bytes, count: result.len), result.is_motion)
  }

  static func encode(_ payload: [String: Any]) throws -> Data {
    try convert(JSONSerialization.data(withJSONObject: payload), using: dg_wire_encode).0
  }

  static func decode(_ data: Data) throws -> Frame {
    let (body, isMotion) = try convert(data, using: dg_wire_decode)
    if isMotion { return .motion(body) }
    guard let value = try JSONSerialization.jsonObject(with: body) as? [String: Any] else { throw Error.invalidFrame }
    return .message(value)
  }
}

// Wrap only after negotiation. Preserve the existing snapshot codec unchanged.
export function actionFrame(frame, actions) { return {frame, actions} }
export function readActionFrame(packet) {
  if (!packet || !Object.hasOwn(packet,'frame') || !packet.actions || typeof packet.actions !== 'object')
    throw Error('Missing action decision')
  return packet
}

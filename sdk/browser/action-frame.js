// Wrap only after negotiation. Preserve the existing snapshot codec unchanged.
export function actionFrame(frame, actions, focus=null) {
  return focus==null ? {frame, actions} : {frame, actions, focus}
}
export function readActionFrame(packet) {
  if (!packet || !Object.hasOwn(packet,'frame') || !packet.actions || typeof packet.actions !== 'object')
    throw Error('Missing action decision')
  return packet
}

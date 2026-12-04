import Foundation

/// Main-thread transport. The host owns admission, decoding and terminal errors.
/// Replacing a connection invalidates pending reads, writes and retry callbacks.
final class MultiplayerSession {
  private(set) var socket: URLSessionWebSocketTask?
  private var deadline: Timer?
  private var retry: Timer?
  private var onFrame: ((Data) throws -> Void)?
  private var onDisconnect: (() -> Void)?

  func stop() {
    deadline?.invalidate()
    deadline = nil
    retry?.invalidate()
    retry = nil
    let previous = socket
    socket = nil
    onFrame = nil
    onDisconnect = nil
    previous?.cancel(with: .goingAway, reason: nil)
  }

  func connect(_ request: URLRequest, timeout: TimeInterval?,
               frame: @escaping (Data) throws -> Void,
               disconnected: @escaping () -> Void) -> URLSessionWebSocketTask {
    stop()
    let task = URLSession.shared.webSocketTask(with: request)
    socket = task
    onFrame = frame
    onDisconnect = disconnected
    if let timeout {
      deadline = Timer.scheduledTimer(withTimeInterval: timeout, repeats: false) { [weak self] timer in
        guard let self, self.deadline === timer else { return }
        self.fail(task)
      }
    }
    task.resume()
    receive(task)
    return task
  }

  func ready() {
    deadline?.invalidate()
    deadline = nil
  }

  func retry(after delay: TimeInterval, _ reconnect: @escaping () -> Void) {
    retry?.invalidate()
    retry = Timer.scheduledTimer(withTimeInterval: delay, repeats: false) { [weak self] timer in
      guard let self, self.retry === timer else { return }
      self.retry = nil
      reconnect()
    }
  }

  func fail(_ task: URLSessionWebSocketTask) {
    guard task === socket else { return }
    let notify = onDisconnect
    stop()
    notify?()
  }

  func send(_ data: Data, then: (() -> Void)? = nil) {
    guard let task = socket else { return }
    task.send(.data(data)) { [weak self] error in
      DispatchQueue.main.async {
        guard let self, self.socket === task else { return }
        if error != nil { self.fail(task) } else { then?() }
      }
    }
  }

  private func receive(_ task: URLSessionWebSocketTask) {
    task.receive { [weak self] result in
      DispatchQueue.main.async {
        guard let self, self.socket === task else { return }
        guard case .success(.data(let data)) = result else {
          self.fail(task)
          return
        }
        do {
          try self.onFrame?(data)
          if self.socket === task { self.receive(task) }
        } catch {
          task.cancel(with: .protocolError, reason: nil)
          self.fail(task)
        }
      }
    }
  }
}

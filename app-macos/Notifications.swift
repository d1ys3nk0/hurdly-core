import Foundation
import UserNotifications

// Event payloads are deliberately not displayed; they can contain operational data.
struct Event: Decodable { let type: String }
func isUpdate(_ line: String) -> Bool {
    guard let data = line.data(using: .utf8), let event = try? JSONDecoder().decode(Event.self, from: data) else { return false }
    return event.type == "update"
}

final class NoRedirect: NSObject, URLSessionTaskDelegate {
    func urlSession(_ session: URLSession, task: URLSessionTask, willPerformHTTPRedirection response: HTTPURLResponse, newRequest request: URLRequest, completionHandler: @escaping (URLRequest?) -> Void) {
        completionHandler(nil)
    }
}

@main struct Notifications {
    static func main() async {
        if CommandLine.arguments == [CommandLine.arguments[0], "--check-events"] {
            while let line = readLine() { print(isUpdate(line) ? "update" : "ignored") }
            return
        }
        let session = URLSession(configuration: .ephemeral, delegate: NoRedirect(), delegateQueue: nil)
        let center = UNUserNotificationCenter.current()
        guard (try? await center.requestAuthorization(options: [.alert])) == true else { return }
        let tokenURL = FileManager.default.homeDirectoryForCurrentUser
            .appendingPathComponent("Library/Application Support/Hurdly/events.token")
        while !Task.isCancelled {
            do {
                let attributes = try FileManager.default.attributesOfItem(atPath: tokenURL.path)
                guard attributes[.type] as? FileAttributeType == .typeRegular,
                      let mode = attributes[.posixPermissions] as? NSNumber, mode.intValue & 0o077 == 0,
                      let owner = attributes[.ownerAccountID] as? NSNumber, owner.uint32Value == getuid() else { throw CocoaError(.fileReadNoPermission) }
                let token = try String(contentsOf: tokenURL, encoding: .utf8).trimmingCharacters(in: .whitespacesAndNewlines)
                guard token.count >= 32, !token.contains("\n"), !token.contains("\r") else { throw CocoaError(.fileReadCorruptFile) }
                var request = URLRequest(url: URL(string: "http://127.0.0.1:8765/v1/events")!)
                request.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization")
                let (bytes, response) = try await session.bytes(for: request)
                guard (response as? HTTPURLResponse)?.statusCode == 200 else { throw CocoaError(.fileReadUnknown) }
                for try await line in bytes.lines where isUpdate(line) {
                    let content = UNMutableNotificationContent()
                    content.title = "Hurdly"
                    content.body = "Gateway state changed."
                    try? await center.add(UNNotificationRequest(identifier: UUID().uuidString, content: content, trigger: nil))
                }
            } catch { /* Retry without logging credentials or event data. */ }
            try? await Task.sleep(nanoseconds: 5_000_000_000)
        }
    }
}

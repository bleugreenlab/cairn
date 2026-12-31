import AppKit

let app = NSApplication.shared
app.setActivationPolicy(.accessory)
let window = NSWindow(
  contentRect: NSRect(x: 40, y: 40, width: 120, height: 80), styleMask: [.borderless],
  backing: .buffered, defer: false)
window.backgroundColor = NSColor(srgbRed: 1, green: 0, blue: 1, alpha: 1)
window.level = NSWindow.Level(rawValue: Int(CGShieldingWindowLevel()))
window.orderFrontRegardless()
DispatchQueue.main.asyncAfter(deadline: .now() + 1) {
  print(window.windowNumber)
  fflush(stdout)
}
DispatchQueue.main.asyncAfter(deadline: .now() + Double(CommandLine.arguments[1])!) { exit(0) }
app.run()

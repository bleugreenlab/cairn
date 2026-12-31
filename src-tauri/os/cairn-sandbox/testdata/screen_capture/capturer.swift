import AVFoundation
import AppKit
import IOSurface
import ScreenCaptureKit

// WHY: every route is confined to one window the test opened, by window id or by a rectangle inside
// that window while nothing covers it. Pixels are compared in memory and never written or printed.
setbuf(stdout, nil)
let route = CommandLine.arguments[1]
let id = CGWindowID(CommandLine.arguments[2])!
let patience = Double(CommandLine.arguments[3])!
let preparedFilter = CommandLine.arguments.dropFirst(4).first
var waitingOn = "setup"

func done(_ verdict: String) -> Never {
  print("\(route): \(verdict)")
  exit(0)
}

func verdict(red: UInt8, green: UInt8, blue: UInt8) -> String {
  red > 180 && green < 100 && blue > 180 ? "CAPTURED" : "image without the test colour"
}

func verdict(_ image: CGImage?) -> String {
  guard let image, image.width > 1, image.height > 1 else { return "no image" }
  var pixel = [UInt8](repeating: 0, count: 4)
  let context = CGContext(
    data: &pixel, width: 1, height: 1, bitsPerComponent: 8, bytesPerRow: 4,
    space: CGColorSpace(name: CGColorSpace.sRGB)!,
    bitmapInfo: CGImageAlphaInfo.premultipliedLast.rawValue)!
  context.draw(
    image,
    in: CGRect(x: -image.width / 2, y: -image.height / 2, width: image.width, height: image.height))
  return verdict(red: pixel[0], green: pixel[1], blue: pixel[2])
}

func verdict(_ buffer: CVPixelBuffer) -> String {
  guard let surface = CVPixelBufferGetIOSurface(buffer)?.takeUnretainedValue() else {
    return "frame without a surface"
  }
  return verdict(surface)
}

func verdict(_ surface: IOSurfaceRef) -> String {
  IOSurfaceLock(surface, .readOnly, nil)
  defer { IOSurfaceUnlock(surface, .readOnly, nil) }
  let row = IOSurfaceGetHeight(surface) / 2 * IOSurfaceGetBytesPerRow(surface)
  let bytes = IOSurfaceGetBaseAddress(surface).assumingMemoryBound(to: UInt8.self)
  let pixel = bytes + row + IOSurfaceGetWidth(surface) / 2 * 4
  return verdict(red: pixel[2], green: pixel[1], blue: pixel[0])
}

func symbol<T>(_ name: String, as type: T.Type) -> T {
  guard let found = dlsym(UnsafeMutableRawPointer(bitPattern: -2), name) else {
    done("symbol absent")
  }
  return unsafeBitCast(found, to: type)
}

func bounds(_ info: [String: Any]) -> CGRect? {
  (info[kCGWindowBounds as String] as? NSDictionary).flatMap {
    CGRect(dictionaryRepresentation: $0 as CFDictionary)
  }
}

func insideOwnWindow() -> CGRect {
  let own = CGWindowListCopyWindowInfo([.optionIncludingWindow], id) as? [[String: Any]] ?? []
  guard let frame = own.first.flatMap(bounds), frame.width == 120, frame.height == 80 else {
    done("not attempted: own window not found")
  }
  let inside = frame.insetBy(dx: 30, dy: 20)
  guard
    let above = CGWindowListCopyWindowInfo([.optionOnScreenAboveWindow], id) as? [[String: Any]],
    !above.contains(where: { bounds($0)?.intersects(inside) ?? true })
  else { done("not attempted: something covers the window") }
  return inside
}

if route == "preflight" {
  done(CGPreflightScreenCaptureAccess() ? "permission held" : "no permission")
}
// WHY: without the permission a capture call can raise a prompt on someone's screen.
if !CGPreflightScreenCaptureAccess() { done("no permission") }
DispatchQueue.global().asyncAfter(deadline: .now() + patience) {
  done("no answer from \(waitingOn)")
}
_ = NSApplication.shared

final class Frames: NSObject, SCStreamOutput, SCStreamDelegate,
  AVCaptureVideoDataOutputSampleBufferDelegate
{
  func stream(_ s: SCStream, didOutputSampleBuffer b: CMSampleBuffer, of: SCStreamOutputType) {
    if let image = b.imageBuffer { done(verdict(image)) }
  }
  func stream(_ s: SCStream, didStopWithError error: Error) { done("error \(error)") }
  func captureOutput(
    _ o: AVCaptureOutput, didOutput b: CMSampleBuffer, from: AVCaptureConnection
  ) {
    if let image = b.imageBuffer { done(verdict(image)) }
  }
}

// WHY: listing windows and capturing one are separate requests to the capture service. A confined
// process is handed a filter made outside the sandbox, so a refused listing cannot stand in for a
// refused capture.
func handedFilter() -> SCContentFilter {
  guard let data = preparedFilter.flatMap({ Data(base64Encoded: $0) }),
    let reader = try? NSKeyedUnarchiver(forReadingFrom: data)
  else { done("not attempted: no filter") }
  reader.requiresSecureCoding = false
  guard let filter = reader.decodeObject(forKey: NSKeyedArchiveRootObjectKey) as? SCContentFilter
  else { done("not attempted: unreadable filter") }
  return filter
}

func streamShape() -> SCStreamConfiguration {
  let shape = SCStreamConfiguration()
  shape.width = 240
  shape.height = 160
  shape.showsCursor = false
  shape.pixelFormat = kCVPixelFormatType_32BGRA
  return shape
}

let frames = Frames()
let queue = DispatchQueue(label: "frames")
var kept: [Any] = []

switch route {
case "setup-only":
  _ = handedFilter()
  _ = streamShape()
  _ = insideOwnWindow()
  Thread.sleep(forTimeInterval: 2)
  done("ready")

case "window-list":
  waitingOn = "CGWindowListCreateImage"
  typealias Create = @convention(c) (CGRect, UInt32, UInt32, UInt32) -> Unmanaged<CGImage>?
  done(verdict(symbol("CGWindowListCreateImage", as: Create.self)(.null, 8, id, 1)?.takeRetainedValue()))


case "screencapture-tool":
  // WHY: the tool can only save to a file, and it takes the picture before it opens the file. Given
  // a destination it cannot write, it says which of the two failed and leaves no picture behind.
  let tool = Process()
  let said = Pipe()
  tool.executableURL = URL(fileURLWithPath: "/usr/sbin/screencapture")
  tool.arguments = ["-x", "-o", "-l\(id)", "/dev/null"]
  tool.standardOutput = said
  tool.standardError = said
  waitingOn = "screencapture"
  try! tool.run()
  let words = String(decoding: said.fileHandleForReading.readDataToEndOfFile(), as: UTF8.self)
  tool.waitUntilExit()
  if words.contains("cannot write file to intended destination") { done("CAPTURED") }
  if words.contains("could not create image from window") { done("no image") }
  done("not attempted: \(words)")

case "display-rect":
  typealias Create = @convention(c) (CGDirectDisplayID, CGRect) -> Unmanaged<CGImage>?
  let create = symbol("CGDisplayCreateImageForRect", as: Create.self)
  let inside = insideOwnWindow()
  waitingOn = "CGDisplayCreateImageForRect"
  done(verdict(create(CGMainDisplayID(), inside)?.takeRetainedValue()))

case "display-stream":
  typealias Handler = @convention(block) (Int32, UInt64, IOSurfaceRef?, OpaquePointer?) -> Void
  typealias Create = @convention(c) (
    CGDirectDisplayID, Int, Int, Int32, CFDictionary?, DispatchQueue, @escaping Handler
  ) -> Unmanaged<CFTypeRef>?
  typealias Start = @convention(c) (CFTypeRef) -> Int32
  let create = symbol("CGDisplayStreamCreateWithDispatchQueue", as: Create.self)
  let start = symbol("CGDisplayStreamStart", as: Start.self)
  let key = symbol("kCGDisplayStreamSourceRect", as: UnsafePointer<CFString>.self).pointee
  let rect = insideOwnWindow().dictionaryRepresentation
  waitingOn = "CGDisplayStream"
  let stream = create(
    CGMainDisplayID(), 60, 40, Int32(kCVPixelFormatType_32BGRA), [key: rect] as CFDictionary, queue
  ) { _, _, surface, _ in if let surface { done(verdict(surface)) } }
  guard let stream = stream?.takeRetainedValue() else { done("no stream") }
  kept.append(stream)
  let started = start(stream)
  if started != 0 { done("start error \(started)") }
  dispatchMain()

case "av-screen-input":
  let inside = insideOwnWindow()
  guard let input = AVCaptureScreenInput(displayID: CGMainDisplayID()) else { done("no input") }
  input.cropRect = CGRect(
    x: inside.minX, y: CGDisplayBounds(CGMainDisplayID()).height - inside.maxY,
    width: inside.width, height: inside.height)
  input.capturesCursor = false
  let output = AVCaptureVideoDataOutput()
  output.videoSettings = [kCVPixelBufferPixelFormatTypeKey as String: kCVPixelFormatType_32BGRA]
  output.setSampleBufferDelegate(frames, queue: queue)
  let session = AVCaptureSession()
  guard session.canAddInput(input), session.canAddOutput(output) else { done("session refused") }
  session.addInput(input)
  session.addOutput(output)
  kept.append(session)
  waitingOn = "AVCaptureSession.startRunning"
  session.startRunning()
  dispatchMain()

case "sck-list", "filter":
  waitingOn = "SCShareableContent"
  Task {
    do {
      let content = try await SCShareableContent.excludingDesktopWindows(
        false, onScreenWindowsOnly: true)
      guard let own = content.windows.first(where: { $0.windowID == id }) else {
        done("own window not listed")
      }
      if route == "sck-list" { done("LISTED") }
      let filter = SCContentFilter(desktopIndependentWindow: own)
      let data = try NSKeyedArchiver.archivedData(
        withRootObject: filter, requiringSecureCoding: false)
      done(data.base64EncodedString())
    } catch { done("error \(error)") }
  }
  dispatchMain()

case "sck-window":
  let filter = handedFilter()
  let shape = streamShape()
  waitingOn = "SCScreenshotManager.captureImage(contentFilter:)"
  Task {
    do {
      done(
        verdict(
          try await SCScreenshotManager.captureImage(contentFilter: filter, configuration: shape)))
    } catch { done("error from \(waitingOn): \(error)") }
  }
  dispatchMain()

case "sck-display":
  guard #available(macOS 15.2, *) else { done("not attempted: needs macOS 15.2") }
  let inside = insideOwnWindow()
  waitingOn = "SCScreenshotManager.captureImage(in:)"
  // WHY: a refused call answers with neither an image nor an error, and the async form of this API
  // crashes on that.
  SCScreenshotManager.captureImage(in: inside) { image, error in
    if let error { done("error from \(waitingOn): \(error)") }
    done(image == nil ? "no image from \(waitingOn)" : verdict(image))
  }
  dispatchMain()

case "sck-stream":
  let stream = SCStream(
    filter: handedFilter(), configuration: streamShape(), delegate: frames)
  kept.append(stream)
  try! stream.addStreamOutput(frames, type: .screen, sampleHandlerQueue: queue)
  waitingOn = "SCStream.startCapture"
  Task {
    do { try await stream.startCapture() } catch { done("error from \(waitingOn): \(error)") }
  }
  dispatchMain()

default:
  done("unknown route")
}

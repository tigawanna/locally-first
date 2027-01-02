// swift-tools-version: 6.1
import PackageDescription

let package = Package(
    name: "EventStore",
    platforms: [.iOS(.v15), .macOS(.v12)],
    products: [.library(name: "EventStore", targets: ["EventStore"])],
    dependencies: [.package(url: "https://github.com/groue/GRDB.swift", from: "7.12.0")],
    targets: [
        .target(name: "EventStore", dependencies: [.product(name: "GRDB", package: "GRDB.swift")]),
    ]
)

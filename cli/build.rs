fn main() {
    // VERSIONINFO metadata for the Windows exe, mirroring app/windows/runner/Runner.rc.
    // Code signing expects ProductName/ProductVersion on all signed binaries.
    if std::env::var_os("CARGO_CFG_WINDOWS").is_some() {
        let mut res = winresource::WindowsResource::new();
        res.set("ProductName", "Flash Share");
        res.set("FileDescription", "Flash Share CLI");
        res.set("CompanyName", "Echo-devs");
        res.set("OriginalFilename", "flash-share-cli.exe");
        res.set("InternalName", "flash-share-cli");
        res.set("LegalCopyright", "Copyright (C) 2022-2026 Echo-devs");
        // FileVersion/ProductVersion are derived from CARGO_PKG_VERSION automatically.
        res.compile().expect("failed to compile Windows resources");
    }
}

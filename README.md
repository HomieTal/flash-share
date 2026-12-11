# Flash Share

[![CI status][ci-badge]][ci-workflow]
[![Translations][translate-badge]][translate-link]
[![Packaging status][packaging-badge]][packaging-link]

[ci-badge]: https://github.com/flash_share/flash_share/actions/workflows/ci.yml/badge.svg
[ci-workflow]: https://github.com/flash_share/flash_share/actions/workflows/ci.yml
[translate-badge]: https://hosted.weblate.org/widget/flash_share/app/svg-badge.svg
[translate-link]: https://hosted.weblate.org/engage/flash_share/
[packaging-badge]: https://repology.org/badge/tiny-repos/flash_share.svg
[packaging-link]: https://repology.org/project/flash_share/versions

[Homepage][homepage] • [Discord][discord] • [GitHub][github] • [Codeberg][codeberg]

[English (Default)](README.md) • [中文](/support/readme/README_ZH.md)

[homepage]: https://flashshare.org
[discord]: https://discord.gg/GSRWmQNP87
[github]: https://github.com/flash_share/flash_share
[codeberg]: https://codeberg.org/flash_share/flash_share

Flash Share is a free, open-source app that allows you to securely share files and messages with nearby devices over your local network without needing an internet connection.

- [About](#about)
- [Sponsors](#sponsors)
- [Screenshots](#screenshots)
- [Download](#download)
- [How It Works](#how-it-works)
- [Dependency Hierarchy](#dependency-hierarchy)
- [Getting Started](#getting-started)
- [Command Line Interface](#command-line-interface)
- [Contributing](#contributing)
  - [Translation](#translation)
  - [Bug Fixes and Improvements](#bug-fixes-and-improvements)
- [Troubleshooting](#troubleshooting)
- [Building](#building)
  - [Android](#android)
  - [iOS](#ios)
  - [macOS](#macos)
  - [Windows](#windows)
  - [Linux](#linux)

## About

Flash Share is a cross-platform app that enables secure communication between devices using a REST API and HTTPS encryption. Unlike other messaging apps that rely on external servers, Flash Share doesn't require an internet connection or third-party servers, making it a fast and reliable solution for local communication.

## Sponsors

This project is tested with BrowserStack

Supported by TestMu AI

<a href="https://www.testmuai.com/?utm_medium=sponsor&utm_source=flash_share" target="_blank">
    <img src="https://flashshare.org/img/sponsors/tesmu.svg" style="vertical-align: middle;" width="250" height="45" />
</a>

## Screenshots

<img src="https://flashshare.org/img/screenshot-iphone.webp" alt="iPhone screenshot" height="300"/> <img src="https://flashshare.org/img/screenshot-pc.webp" alt="PC screenshot" height="300"/>

## Download

[![Packaging status](https://repology.org/badge/tiny-repos/flash_share.svg)](https://repology.org/project/flash_share/versions)

It is recommended to download the app either from an app store or from a package manager because the app does not have an auto-update.

| Windows                 | macOS                   | Linux              | Android        | iOS           | Fire OS    |
|-------------------------|-------------------------|--------------------|----------------|---------------|------------|
| [Winget][]              | [App Store][]           | [Flathub][]        | [Play Store][] | [App Store][] | [Amazon][] |
| [Scoop][]               | [Homebrew][]            | [Nixpkgs][]        | [F-Droid][]    |               |            |
| [Chocolatey][]          | [DMG Installer][latest] | [Snap][]           | [APK][latest]  |               |            |
| [EXE Installer][latest] |                         | [AUR][]            |                |               |            |
| [Portable ZIP][latest]  |                         | [TAR][latest]      |                |               |            |
|                         |                         | [DEB][latest]      |                |               |            |
|                         |                         | [AppImage][latest] |                |               |            |

Read more about [distribution channels][].

Windows binaries are signed. Read more about the [Code signing policy][].

> [!CAUTION]
> **Unofficial MSIX preview:** you can try builds from the latest commits at [flashshare.ob-buff.dev](https://flashshare.ob-buff.dev/). Stability is not guaranteed and all custom code tweaks are listed on that site.

[windows store]: https://www.microsoft.com/store/apps/9NCB4Z0TZ6RR
[app store]: https://apps.apple.com/us/app/flash_share/id1661733229
[play store]: https://play.google.com/store/apps/details?id=org.flashshare.flash_share_app
[f-droid]: https://f-droid.org/packages/org.flashshare.flash_share_app
[amazon]: https://www.amazon.com/dp/B0BW6MP732
[winget]: https://github.com/microsoft/winget-pkgs/tree/master/manifests/l/FlashShare/FlashShare
[scoop]: https://scoop.sh/#/apps?s=0&d=1&o=true&q=flash_share&id=fb88113be361ca32c0dcac423cb4afdeda0b0c66
[chocolatey]: https://community.chocolatey.org/packages/flash_share
[homebrew]: https://formulae.brew.sh/cask/flash_share
[flathub]: https://flathub.org/apps/details/org.flashshare.flash_share_app
[nixpkgs]: https://search.nixos.org/packages?show=flash_share
[snap]: https://snapcraft.io/flash_share
[aur]: https://aur.archlinux.org/packages/flash_share-bin
[latest]: https://github.com/flash_share/flash_share/releases/latest
[distribution channels]: https://github.com/flash_share/flash_share/blob/main/CONTRIBUTING.md#distribution
[code signing policy]: https://github.com/flash_share/flash_share/blob/main/CODE_SIGNING.md

**Compatibility**

| Platform | Minimum Version | Note                                                                                                                        |
|----------|-----------------|-----------------------------------------------------------------------------------------------------------------------------|
| Android  | 7.0             | The last version to support Android 5 and 6 is v1.17.0.                                                                     |
| iOS      | 13.0            | The last version to support iOS 12 is v1.17.0. Sharing from other apps requires iOS 14 or later.                               |
| macOS    | 11 Big Sur      | Use OpenCore Legacy Patcher 2.0.2 (See [#1005](https://github.com/flash_share/flash_share/issues/1005#issuecomment-2449899384)) |
| Windows  | 10              | The last version to support Windows 7 is v1.15.4.   |
| Linux    | N.A.            | Deps: Gnome: `xdg-desktop-portal` and `xdg-desktop-portal-gtk`, KDE: `xdg-desktop-portal` and `xdg-desktop-portal-kde`      |

## Setup

In most cases, Flash Share should work out of the box. However, if you are having trouble sending or receiving files, you may need to configure your firewall to allow Flash Share to communicate over your local network.

| Traffic Type | Protocol | Port  | Action |
|--------------|----------|-------|--------|
| Incoming     | TCP, UDP | 53317 | Allow  |
| Outgoing     | TCP, UDP | Any   | Allow  |

On Linux, for example with `ufw`: `sudo ufw allow 53317`. With `firewalld`: `sudo firewall-cmd --permanent --add-port=53317/tcp`, `sudo firewall-cmd --permanent --add-port=53317/udp`, then `sudo firewall-cmd --reload`.

Also make sure to disable AP isolation on your router. It should be usually disabled by default but some routers may have it enabled (especially guest networks).
See [troubleshooting](#troubleshooting) for more information.

**Portable Mode**

(Introduced in v1.13.0)

Create a file named `settings.json` located in the same directory as the executable.
This file can be empty.
The app will use this file to store settings instead of the default location.

**Start hidden**

(Updated in v1.15.0)

To start the app hidden (only in tray), use the `--hidden` flag (example: `flash_share_app.exe --hidden`).

On v1.14.0 and earlier, the app starts hidden if `autostart` flag is set, and the hidden setting is enabled.

## How It Works

Flash Share uses a secure communication protocol that allows devices to communicate with each other using a REST API. All data is sent securely over HTTPS, and the TLS/SSL certificate is generated on the fly on each device, ensuring maximum security.

For more information on the Flash Share Protocol, see the [documentation](https://github.com/flash_share/protocol).

## Dependency Hierarchy

![Dependency hierarchy](support/docs/dependency-hierarchy.svg)

## Getting Started

To compile Flash Share from the source code, follow these steps:

1. Install Flutter [directly](https://flutter.dev) or using [fvm](https://fvm.app) (see [version required](.fvmrc))
2. Install [Rust](https://www.rust-lang.org/tools/install)
3. Clone the `Flash Share` repository
4. Run `cd app` to enter the app directory
5. Run `flutter pub get` to download dependencies
6. Run `flutter run` to start the app

> [!NOTE]
> Flash Share currently requires an older Flutter version (specified in [.fvmrc](.fvmrc))
> and thus build issues may be caused by a mismatch between the required and the (system-wide) installed Flutter version.  
> To make development more consistent, Flash Share uses [fvm](https://fvm.app) to manage the project Flutter version.
> After installing `fvm`, run `fvm flutter` instead of `flutter`.

## Command Line Interface

The Flash Share CLI is a terminal client built on Flash Share Protocol v2.

Linux CLI archives on the [releases page](https://github.com/flash_share/flash_share/releases) are available for x86-64 and ARM64. Use the `-musl.tar.gz` archives for Alpine Linux (static musl binaries); the other Linux CLI archives use glibc.

On macOS and Linux, install the CLI with [Homebrew](https://brew.sh):

```shell
brew update
brew install flash-share-cli
```

To upgrade an existing installation:

```shell
brew update
brew upgrade flash-share-cli
```

Run `flash-share-cli --help` to see every available option and hotkey.

Use the `send` command with one or more files, directories, or a mixture of both:

```shell
flash-share-cli send report.pdf photo.jpg ./project-backup
```

The command opens the discovered-device list; select the destination interactively
and press Enter to start the transfer.

To select the destination without an interactive device list, pass its exact alias
or IP address:

```shell
flash-share-cli send --to "Cute Tomato" report.pdf
flash-share-cli send --to 192.168.27.26 report.pdf
```

An alias must uniquely identify a discovered device. An IP address is probed directly
over HTTPS on Flash Share's default port (`53317`).

To send a text message instead of files, use `--text` together with `--to`.
Pass `-` to read the text from stdin:

```shell
flash-share-cli send --to "Cute Tomato" --text "https://flashshare.org"
echo "Hello" | flash-share-cli send --to "Cute Tomato" --text -
```

A single trailing line break is dropped from stdin. Text longer than 64 KB is sent as
a `.txt` file instead. Stdin must be UTF-8 and at most 16 MB; send other data as a file.

Directories are collected recursively. Their selected root names and nested paths
are preserved on the receiver. Empty directories are not sent because Flash Share
transfers file entries rather than directory entries.

## Documentation

Design notes for the transfer stack live in [`docs/`](docs/):

| Document | Covers |
| --- | --- |
| [`CHUNK_ENGINE.md`](docs/CHUNK_ENGINE.md) | chunk scheduling, adaptive workers, retries, verification, pause |
| [`TRANSFER_PROTOCOL.md`](docs/TRANSFER_PROTOCOL.md) | the v2 HTTP wire contract and the WebRTC frame format |
| [`RESUME_AND_RECOVERY.md`](docs/RESUME_AND_RECOVERY.md) | in-session and persistent resume, cleanup, failure matrix |
| [`PERFORMANCE.md`](docs/PERFORMANCE.md) | how throughput is measured and the resulting numbers |

## Contributing

We welcome contributions from anyone interested in helping improve Flash Share. If you'd like to contribute, there are a few ways to get involved:

### Translation

You can help translate Flash Share into other languages. We use the [Weblate](https://hosted.weblate.org/projects/flash_share/app) platform to manage translations.

Alternatively, you can also contribute by forking this repository and adding translations manually.

The translations are located in the [app/assets/i18n](https://github.com/flash_share/flash_share/tree/main/app/assets/i18n) directory. Edit the `_missing_translations_<locale>.json` or `strings_<locale>.i18n.json` file to add or update translations.

<a href="https://hosted.weblate.org/engage/flash_share/">
<img src="https://hosted.weblate.org/widget/flash_share/app/multi-auto.svg" alt="Translation status" />
</a>

**_Take note:_ Fields decorated with `@` are not meant to be translated; they are not used in the app in any way, being merely informative text about the file or to give context to the translator.**

### Bug Fixes and Improvements

- **Bug Fixes:** If you find a bug, please create a pull request with a clear description of the issue and how to fix it.
- **Improvements:** Have an idea for how to improve Flash Share? Please create an issue first to discuss why the improvement is needed.

For more information, see the [contributing guide](https://github.com/flash_share/flash_share/blob/main/CONTRIBUTING.md).

## Troubleshooting

| Issue              | Platform (Sending) | Platform (Receiving) | Solution                                                                                                                                |
|--------------------|--------------------|----------------------|-----------------------------------------------------------------------------------------------------------------------------------------|
| Device not visible | Any                | Any                  | Make sure to disable AP-Isolation on your router. If it is enabled, connections between devices are forbidden.                          |
| Device not visible | Any                | Windows              | Make sure to configure your network as a "private" network. Windows might be more restrictive when the network is configured as public. |
| Device not visible | macOS, iOS         | Any                  | You can try to toggle the "Local Network" permission under "Privacy" in the OS settings.                                                |
| Device not visible | Any                | Any                  | If a VPN is active, allow local/LAN traffic or temporarily disable the VPN. Some VPNs block local network connections by default.       |
| Device not visible | Any                | Any                  | Use manual sending to enter the receiver's IP address directly. If that works, add the device to favorites so it is probed directly.    |
| Speed too slow     | Any                | Any                  | Use 5 Ghz; Disable encryption on both devices                                                                                           |
| Speed too slow     | Any                | Android              | Known issue. https://github.com/flutter-cavalry/saf_stream/issues/4                                                                     |

## Building

These commands are intended for maintainers only. Make sure to run them from the `app` directory.

### Android

Traditional APK

```bash
flutter build apk
```

AppBundle for Google Play

```bash
flutter build appbundle
```

### iOS

```bash
flutter build ipa
```

### macOS

```bash
flutter build macos
```

### Windows

**Traditional**

```bash
flutter build windows
```

**Local MSIX App**

```bash
flutter pub run msix:create
```

**Store ready**

```bash
flutter pub run msix:create --store
```

### Linux

**Traditional**

```bash
flutter build linux
```

**AppImage**

```bash
appimage-builder --recipe AppImageBuilder.yml
```

**Snap**

Instructions in [flash_share/snap/README.md](https://github.com/flash_share/snap/blob/main/README.md)

## Contributors

<a href="https://github.com/flash_share/flash_share/graphs/contributors">
  <img src="https://contrib.rocks/image?repo=flash_share/flash_share"  alt="Flash Share Contributors"/>
</a>

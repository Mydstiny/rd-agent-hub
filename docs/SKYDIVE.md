# Optional Skydive controls on macOS

The companion can request a launch of the Skydive app bundled with ChatGPT, target its focused text field through macOS Accessibility, report the **system** pointer and send short voice streams to an existing BlackHole 2ch device. This uses public macOS interfaces. It cannot read an agent trace, prove who moved the pointer, confirm model execution or request a task cancellation. Watch the same desktop through your chosen remote protocol to confirm what actually happened.

## Set up on the Mac

1. Verify that ChatGPT includes `/Applications/ChatGPT.app/Contents/Resources/Skydive.app`. In this integration the supported bundle identifier is `com.openai.sky.dive` with Team ID `2DC432GLL2`. The installed bundle may have additional system requirements.
2. Pair RemoteDesktop with this Mac. Confirm the device is an operator with effective Full access. In the local Hub settings enable **Allow remote Skydive**. This is off on first install and upgrade. Enable only for trusted operators. The toggle applies to all eligible operators on this Mac.
3. To dictate text via a focused input, grant Accessibility to the Hub in System Settings. Leave the Mac unlocked. Use the remote desktop to put Skydive in front and select the empty message composer. If a launch request opens no window, bring up Skydive manually. Existing drafts block insertion.
4. For voice, install [BlackHole 2ch](https://github.com/ExistentialAudio/BlackHole) separately and select it as the input for Skydive. Confirm Skydive is listening. **Other apps listening to that input may hear the stream.** The Hub only writes to the device with UID `BlackHole2ch_UID`. It does not install a driver, change system routing, record the Mac microphone, or fall back to speakers. If the input cannot be chosen, use text. Leave a short pause after speaking before release, as stopping discards buffered audio.

To withdraw access, disable the setting locally. Pausing the Hub or closing the full connection stops remote voice. Sending instructions requires a new explicit user action. A failed or uncertain send should be checked in the remote view before trying again.

## Companion contract

The optional endpoint is `POST /v2/skydive` with JSON up to 32 KiB. The mTLS identity must also hold the same active full-scope WebSocket. Viewer and text-helper-only sessions cannot use this endpoint. The generated v2 harness protocol is unchanged. Treat a missing endpoint as unsupported. Application results have `ok` and `code` and are served with `Cache-Control: no-store`.

| Operation | Request and response |
| --- | --- |
| `status` | `installed`, `running`, `accessibility`, `blackHole`, `displayCount`. When available, `x` and `y` are pixel offsets within `displayId` (string) with `width` and `height`. The position is sampled from the current console. Verify the display and account for scaling, crop and letterboxing before following it. |
| `open` | `OPENED` means macOS accepted the launch request. No window, focus or readiness guarantee. |
| `send` | `opId` and the original `text` (1–8192 UTF-8 bytes). The Hub retains up to 256 in-memory device/operation receipts with a content hash. The bounded cache resets on restart. `SENT` means a unique sibling Send button accepted an Accessibility press. `FILLED` means submit manually. If the effect is unclear, inspect the desktop. |
| `mic.start` | Requires running, signed Skydive and a compatible BlackHole 2ch output. Returns an exclusive `streamId`. |
| `mic.data` | Same stream, increasing `seq` from zero and standard base64 `pcm` for mono 16 kHz S16LE, at most 8,000 decoded bytes. Wrong sequence ends the stream. |
| `mic.stop` | Same `streamId`. No implicit restart. The watchdog also closes on invalid access, lock, app exit, three seconds idle or sixty seconds total. |

## Checks

Build on macOS with the Xcode command line tools installed. The test fixture below only renders to memory. The loopback test uses a temporary Hub and a test adapter.

```sh
cargo test --locked -p hub-core --lib --test m1_e2e skydive
xcrun --sdk macosx clang -fobjc-arc -Wall -Werror -fsanitize=address,undefined \
  crates/hub-core/tests/skydive_fifo.m -framework AppKit -framework Security \
  -framework ApplicationServices -framework CoreAudio -o target/sky-fixture
target/sky-fixture
```

Device acceptance still requires checking the installed Skydive version's actual Accessibility tree, input selection and audio delivery, focus changes, lock and disconnect, multiple display layouts and a real remote session. Verify that existing drafts, other apps and unsupported fields remain untouched.

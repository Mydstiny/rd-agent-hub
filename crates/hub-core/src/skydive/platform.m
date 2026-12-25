// Public macOS APIs only. The screen/pointer and Skydive are not a harness event feed.
#import <AppKit/AppKit.h>
#import <ApplicationServices/ApplicationServices.h>
#import <CoreAudio/CoreAudio.h>
#import <Security/Security.h>
#import <stdatomic.h>
#import <dlfcn.h>
#import <unistd.h>

static NSString *const bundle = @"com.openai.sky.dive";
static NSString *const host = @"/Applications/ChatGPT.app";
static NSString *const installation = @"/Applications/ChatGPT.app/Contents/Resources/Skydive.app";

static bool unlocked(void) {
    NSDictionary *session = CFBridgingRelease(CGSessionCopyCurrentDictionary());
    return session && [session[(__bridge NSString *)kCGSessionOnConsoleKey] boolValue]
        && [session[(__bridge NSString *)kCGSessionLoginDoneKey] boolValue]
        && [session[(__bridge NSString *)kCGSessionUserIDKey] unsignedIntValue] == getuid()
        && ![session[@"CGSSessionScreenIsLocked"] boolValue];
}

// Bind the static app before launch and the running process before interacting with its AX tree.
static bool signedSkydive(pid_t pid) {
    SecRequirementRef req = NULL;
    CFStringRef requirement = CFSTR("anchor apple generic and identifier \"com.openai.sky.dive\" and certificate leaf[subject.OU] = \"2DC432GLL2\"");
    if (SecRequirementCreateWithString(requirement, kSecCSDefaultFlags, &req) != errSecSuccess) return false;
    bool valid = false;
    if (pid > 0) {
        SecCodeRef code = NULL;
        NSDictionary *attrs = @{(__bridge NSString *)kSecGuestAttributePid: @(pid)};
        if (SecCodeCopyGuestWithAttributes(NULL, (__bridge CFDictionaryRef)attrs, kSecCSDefaultFlags, &code) == errSecSuccess) {
            valid = SecCodeCheckValidity(code, kSecCSDefaultFlags, req) == errSecSuccess;
            CFRelease(code);
        }
    } else {
        SecStaticCodeRef code = NULL;
        NSURL *url = [NSURL fileURLWithPath:installation];
        if (SecStaticCodeCreateWithPath((__bridge CFURLRef)url, kSecCSDefaultFlags, &code) == errSecSuccess) {
            valid = SecStaticCodeCheckValidity(code, kSecCSStrictValidate, req) == errSecSuccess;
            CFRelease(code);
        }
    }
    CFRelease(req);
    return valid;
}

// ChatGPT runs Skydive from inside itself or, in newer versions, from a copy it keeps in the user's Codex
// folder. Whoever talks to it checks its signature as well (`signedSkydive`).
static bool knownPlace(NSString *path) {
    return [path isEqualToString:installation]
        || ([path hasPrefix:[NSHomeDirectory() stringByAppendingString:@"/"]]
            && [path hasSuffix:@"/skydive/Skydive.app"]);
}

static NSRunningApplication *running(void) {
    NSArray<NSRunningApplication *> *apps = [NSRunningApplication runningApplicationsWithBundleIdentifier:bundle];
    NSRunningApplication *app = apps.firstObject;
    if (apps.count != 1 || app.terminated || !knownPlace(app.bundleURL.path)) return nil;
    return app;
}

int32_t rd_sky_available(void) {
    @autoreleasepool {
        pid_t pid = running().processIdentifier;
        return pid > 0 && unlocked() && signedSkydive(pid) ? pid : 0;
    }
}

static AudioDeviceID blackHole(void) {
    CFStringRef uid = CFSTR("BlackHole2ch_UID");
    AudioDeviceID id = kAudioObjectUnknown;
    AudioObjectPropertyAddress address = {
        kAudioHardwarePropertyTranslateUIDToDevice, kAudioObjectPropertyScopeGlobal, 0
    };
    UInt32 size = sizeof(id);
    if (AudioObjectGetPropertyData(kAudioObjectSystemObject, &address, sizeof(uid), &uid, &size, &id) != noErr
        || id == kAudioObjectUnknown) return kAudioObjectUnknown;
    address.mSelector = kAudioDevicePropertyDeviceUID;
    CFStringRef actual = NULL;
    size = sizeof(actual);
    if (AudioObjectGetPropertyData(id, &address, 0, NULL, &size, &actual) != noErr || !actual)
        return kAudioObjectUnknown;
    bool matches = CFEqual(actual, uid);
    CFRelease(actual);
    return matches ? id : kAudioObjectUnknown;
}

typedef struct {
    bool installed, running, accessibility, blackHole;
    uint32_t displayCount, displayId, x, y, width, height;
    // Where the keyboard is in the frontmost app: 1 the caret, 2 the focused control, 3 its window; 0 unknown.
    // A rectangle in the pixels of the display it is on, never text or the app's name.
    uint32_t focusKind, focusDisplayId, focusX, focusY, focusWidth, focusHeight, focusDisplayWidth, focusDisplayHeight;
} RDStatus;

static id attr(id element, CFStringRef key);

static bool isElement(id value) {
    return value && CFGetTypeID((__bridge CFTypeRef)value) == AXUIElementGetTypeID();
}

static bool frameOf(id element, CGRect *out) {
    id position = attr(element, kAXPositionAttribute);
    id size = attr(element, kAXSizeAttribute);
    if (!position || !size || CFGetTypeID((__bridge CFTypeRef)position) != AXValueGetTypeID()
        || CFGetTypeID((__bridge CFTypeRef)size) != AXValueGetTypeID()) return false;
    CGPoint p = CGPointZero;
    CGSize s = CGSizeZero;
    if (!AXValueGetValue((__bridge AXValueRef)position, kAXValueCGPointType, &p)
        || !AXValueGetValue((__bridge AXValueRef)size, kAXValueCGSizeType, &s)) return false;
    if (!(s.width >= 1) || !(s.height >= 1)) return false;
    *out = CGRectMake(p.x, p.y, s.width, s.height);
    return true;
}

static bool caretOf(id element, CGRect *out) {
    id range = attr(element, kAXSelectedTextRangeAttribute);
    if (!range || CFGetTypeID((__bridge CFTypeRef)range) != AXValueGetTypeID()) return false;
    CFTypeRef bounds = NULL;
    if (AXUIElementCopyParameterizedAttributeValue((__bridge AXUIElementRef)element,
            kAXBoundsForRangeParameterizedAttribute, (__bridge CFTypeRef)range, &bounds) != kAXErrorSuccess || !bounds)
        return false;
    CGRect r = CGRectZero;
    bool ok = CFGetTypeID(bounds) == AXValueGetTypeID() && AXValueGetValue((AXValueRef)bounds, kAXValueCGRectType, &r);
    CFRelease(bounds);
    // An empty selection has a caret of no width; a field that reports no geometry answers with a zero rect.
    if (!ok || !(r.size.height >= 1) || (r.origin.x == 0 && r.origin.y == 0)) return false;
    if (r.size.width < 1) r.size.width = 1;
    *out = r;
    return true;
}

// Read-only, with a short timeout: a status poll must not hang on an app that does not answer Accessibility.
static void readFocus(RDStatus *out) {
    if (!out->accessibility) return;
    id system = CFBridgingRelease(AXUIElementCreateSystemWide());
    if (!system) return;
    AXUIElementSetMessagingTimeout((__bridge AXUIElementRef)system, 0.12);
    id app = attr(system, kAXFocusedApplicationAttribute);
    if (!isElement(app)) return;
    AXUIElementSetMessagingTimeout((__bridge AXUIElementRef)app, 0.12);
    CGRect rect = CGRectZero;
    uint32_t kind = 0;
    id element = attr(app, kAXFocusedUIElementAttribute);
    if (isElement(element)) {
        if (caretOf(element, &rect)) kind = 1;
        else if (frameOf(element, &rect)) kind = 2;
    }
    if (!kind) {
        id window = attr(app, kAXFocusedWindowAttribute);
        if (isElement(window) && frameOf(window, &rect)) kind = 3;
    }
    if (!kind) return;
    CGDirectDisplayID display = 0;
    uint32_t found = 0;
    CGPoint centre = CGPointMake(CGRectGetMidX(rect), CGRectGetMidY(rect));
    if (CGGetDisplaysWithPoint(centre, 1, &display, &found) != kCGErrorSuccess || !found) return;
    CGRect bounds = CGDisplayBounds(display);
    uint32_t width = (uint32_t)CGDisplayPixelsWide(display);
    uint32_t height = (uint32_t)CGDisplayPixelsHigh(display);
    CGRect shown = CGRectIntersection(rect, bounds);
    if (CGRectIsEmpty(bounds) || !width || !height || CGRectIsNull(shown) || !(shown.size.height >= 1)) return;
    double sx = width / bounds.size.width, sy = height / bounds.size.height;
    out->focusKind = kind;
    out->focusDisplayId = display;
    out->focusDisplayWidth = width;
    out->focusDisplayHeight = height;
    out->focusX = MIN(width - 1, (uint32_t)((shown.origin.x - bounds.origin.x) * sx));
    out->focusY = MIN(height - 1, (uint32_t)((shown.origin.y - bounds.origin.y) * sy));
    out->focusWidth = MAX(1u, MIN(width - out->focusX, (uint32_t)(shown.size.width * sx)));
    out->focusHeight = MAX(1u, MIN(height - out->focusY, (uint32_t)(shown.size.height * sy)));
}

// Whether macOS lets the Hub control Skydive. Since 27.3 that is allowed per app, and AXIsProcessTrusted is true as
// soon as any app is; the option naming the app is looked up, because older systems do not have it.
static bool trusted(void) {
    CFStringRef const *target = dlsym(RTLD_DEFAULT, "kAXTrustedCheckOptionTargetBundleIdentifier");
    if (!target || !*target) return AXIsProcessTrusted();
    return AXIsProcessTrustedWithOptions((__bridge CFDictionaryRef)@{(__bridge id)*target: bundle});
}

bool rd_sky_status(RDStatus *out) {
    @autoreleasepool {
        if (!unlocked()) return false;
        out->installed = [NSFileManager.defaultManager fileExistsAtPath:installation];
        out->running = running() != nil;
        out->accessibility = trusted();
        out->blackHole = blackHole() != kAudioObjectUnknown;
        readFocus(out);
        CGEventRef event = CGEventCreate(NULL);
        if (event == NULL) return true;
        CGPoint point = CGEventGetLocation(event);
        CFRelease(event);
        CGDirectDisplayID display = 0;
        uint32_t found = 0;
        if (CGGetActiveDisplayList(0, NULL, &out->displayCount) != kCGErrorSuccess ||
            CGGetDisplaysWithPoint(point, 1, &display, &found) != kCGErrorSuccess || !found) return true;
        CGRect bounds = CGDisplayBounds(display);
        if (!CGRectContainsPoint(bounds, point) || CGRectIsEmpty(bounds)) return true;
        out->displayId = display;
        out->width = (uint32_t)CGDisplayPixelsWide(display);
        out->height = (uint32_t)CGDisplayPixelsHigh(display);
        if (out->width && out->height) {
            out->x = MIN(out->width-1, (uint32_t)((point.x - bounds.origin.x) * out->width / bounds.size.width));
            out->y = MIN(out->height-1, (uint32_t)((point.y - bounds.origin.y) * out->height / bounds.size.height));
        }
        return true;
    }
}

static id attr(id element, CFStringRef key) {
    CFTypeRef value = NULL;
    if (!element || AXUIElementCopyAttributeValue((__bridge AXUIElementRef)element, key, &value) != kAXErrorSuccess)
        return nil;
    return CFBridgingRelease(value);
}

static bool owned(id element, pid_t pid) {
    pid_t found = 0;
    return element && CFGetTypeID((__bridge CFTypeRef)element) == AXUIElementGetTypeID()
        && AXUIElementGetPid((__bridge AXUIElementRef)element, &found) == kAXErrorSuccess && found == pid;
}

static bool focused(id app, id field, pid_t pid) {
    return unlocked() && running().processIdentifier == pid && running().active
        && owned(field, pid) && [attr(app, kAXFocusedUIElementAttribute) isEqual:field]
        && [attr(field, kAXEnabledAttribute) boolValue] && [attr(field, kAXFocusedAttribute) boolValue];
}

// Skydive is running but another app is in front: bring it forward, as opening it would. Nothing is typed here.
static void bringForward(pid_t pid) {
    NSRunningApplication *app = running();
    if (!app || app.processIdentifier != pid || app.active) return;
    [app activateWithOptions:NSApplicationActivateAllWindows];
    for (int i = 0; i < 12; i++) {
        usleep(50000);
        NSRunningApplication *now = running();
        if (!now || now.processIdentifier != pid || now.active) return;
    }
}

// The one text area of the focused window, if there is exactly one: bounded, inside the verified process only.
static void collectTextAreas(id element, pid_t pid, int depth, int *visited, NSMutableArray *found) {
    if (depth > 7 || *visited > 240 || found.count > 1 || !owned(element, pid)) return;
    *visited += 1;
    NSString *role = attr(element, kAXRoleAttribute);
    if ([role isEqual:@"AXTextArea"]) { [found addObject:element]; return; }
    NSArray *children = attr(element, kAXChildrenAttribute);
    if (![children isKindOfClass:NSArray.class] || children.count > 48) return;
    for (id child in children) collectTextAreas(child, pid, depth + 1, visited, found);
}

static void focusComposer(id app, pid_t pid) {
    id window = attr(app, kAXFocusedWindowAttribute);
    if (!owned(window, pid)) return;
    NSMutableArray *found = [NSMutableArray array];
    int visited = 0;
    collectTextAreas(window, pid, 0, &visited, found);
    if (found.count != 1) return;
    id field = found.firstObject;
    if (![attr(field, kAXEnabledAttribute) boolValue]) return;
    AXUIElementSetAttributeValue((__bridge AXUIElementRef)field, kAXFocusedAttribute, kCFBooleanTrue);
    usleep(60000);
}

static bool isSendLabel(NSString *s) {
    if (![s isKindOfClass:NSString.class]) return false;
    return [@[@"send", @"send message", @"发送", @"发送消息"] containsObject:s.lowercaseString];
}

// A direct sibling only, never an app-wide search, generic default button, or global keystroke.
static id sendButton(id field, pid_t pid) {
    id parent = attr(field, kAXParentAttribute);
    if (!owned(parent, pid) || ![attr(parent, kAXRoleAttribute) isEqual:@"AXGroup"]) return nil;
    NSArray *children = attr(parent, kAXChildrenAttribute);
    if (![children isKindOfClass:NSArray.class] || children.count > 12 || ![children containsObject:field]) return nil;
    id result = nil;
    for (id child in children) {
        if (!owned(child, pid)) return nil;
        NSString *role = attr(child, kAXRoleAttribute);
        if (([role isEqual:@"AXTextArea"] || [role isEqual:@"AXTextField"]) && ![child isEqual:field]) return nil;
        if (![role isEqual:@"AXButton"]) continue;
        if (isSendLabel(attr(child, kAXTitleAttribute)) || isSendLabel(attr(child, kAXDescriptionAttribute))) {
            if (result) return nil;
            result = child;
        }
    }
    return result;
}

typedef bool (*CheckLease)(const void *);
const char *rd_sky_command(const uint8_t *text, size_t len, CheckLease check, const void *ctx) {
    @autoreleasepool {
        if (!unlocked()) return "LOCKED";
        if (!text) {
            if (!signedSkydive(0)) return "NOT_INSTALLED";
            if (!check(ctx) || !unlocked()) return "FORBIDDEN";
            NSTask *task = [NSTask new];
            task.executableURL = [NSURL fileURLWithPath:@"/usr/bin/open"];
            // ChatGPT's own way to bring Skydive up. Opened directly, the app inside ChatGPT quits at once
            // because nobody hands it a session.
            task.arguments = @[@"-a", host, @"codex://skydive"];
            task.standardError = NSFileHandle.fileHandleWithNullDevice;
            if (![task launchAndReturnError:nil]) return "OPEN_FAILED";
            [task waitUntilExit];
            if (task.terminationStatus != 0) return "OPEN_FAILED";
            // Accepted is not shown: say it is open only once it runs.
            for (int i = 0; i < 35; i++) {
                if (rd_sky_available()) return "OPENED";
                usleep(100000);
            }
            return "NOT_RUNNING";
        }
        if (!trusted()) return "AX_REQUIRED";
        pid_t pid = rd_sky_available();
        if (!pid) return "NOT_RUNNING";
        NSString *message = [[NSString alloc] initWithBytes:text length:len encoding:NSUTF8StringEncoding];
        if (!message.length) return "BAD_REQUEST";
        id app = CFBridgingRelease(AXUIElementCreateApplication(pid));
        if (!app) return "FOCUS_REQUIRED";
        AXUIElementSetMessagingTimeout((__bridge AXUIElementRef)app, 0.35);
        id field = attr(app, kAXFocusedUIElementAttribute);
        if (!focused(app, field, pid)) {
            // The instruction comes from a phone: nobody is at the Mac to click Skydive's field first. Bring the
            // app forward and, if its window has exactly one text area, put the keyboard there; every check below
            // still has to pass on the field that ends up focused.
            if (!check(ctx)) return "FORBIDDEN";
            bringForward(pid);
            field = attr(app, kAXFocusedUIElementAttribute);
            if (!focused(app, field, pid)) {
                focusComposer(app, pid);
                field = attr(app, kAXFocusedUIElementAttribute);
            }
        }
        if (!focused(app, field, pid)) return "FOCUS_REQUIRED";
        NSString *role = attr(field, kAXRoleAttribute);
        NSString *subrole = attr(field, kAXSubroleAttribute);
        if (!([role isEqual:@"AXTextArea"] || [role isEqual:@"AXTextField"])
            || (subrole && ![subrole isEqual:@"AXStandardTextField"] && ![subrole isEqual:@"AXUnknown"]))
            return "FOCUS_REQUIRED";
        id button = sendButton(field, pid);
        // A single-line field with no send control could instead be a preferences or search box.
        if (!button && ![role isEqual:@"AXTextArea"]) return "FOCUS_REQUIRED";
        AXUIElementRef element = (__bridge AXUIElementRef)field;
        Boolean writable = false;
        if (AXUIElementIsAttributeSettable(element, kAXValueAttribute, &writable) != kAXErrorSuccess || !writable)
            return "FOCUS_REQUIRED";
        if (!focused(app, field, pid)) return "FOCUS_REQUIRED";
        NSNumber *count = attr(field, kAXNumberOfCharactersAttribute);
        if (![count isKindOfClass:NSNumber.class]) return "FOCUS_REQUIRED";
        if (count.integerValue != 0) return "DRAFT_EXISTS";
        if (!check(ctx)) return "FORBIDDEN";
        AXError error = AXUIElementSetAttributeValue(element, kAXValueAttribute, (__bridge CFStringRef)message);
        if (error == kAXErrorCannotComplete) return "OUTCOME_UNKNOWN";
        if (error != kAXErrorSuccess) return "WRITE_FAILED";
        if (!focused(app, field, pid) || ![attr(field, kAXValueAttribute) isEqual:message]) return "OUTCOME_UNKNOWN";
        if (!button || ![button isEqual:sendButton(field, pid)] || ![attr(button, kAXEnabledAttribute) boolValue])
            return "FILLED";
        if (!focused(app, field, pid) || ![attr(field, kAXValueAttribute) isEqual:message] || !check(ctx)) return "FILLED";
        error = AXUIElementPerformAction((__bridge AXUIElementRef)button, kAXPressAction);
        if (error == kAXErrorCannotComplete) return "OUTCOME_UNKNOWN";
        return error == kAXErrorSuccess ? "SENT" : "FILLED";
    }
}

// The I/O proc is attached to this *specific* AudioDeviceID. It cannot follow a
// system output change to speakers. HAL runs a single reader, Rust serializes writes.
enum { Capacity = 65536 };
typedef struct {
    AudioDeviceID device;
    AudioDeviceIOProcID proc;
    uint32_t sampleRate, phase;
    float previous;
    atomic_uint read, write;
    atomic_bool closing, failed;
    float fifo[Capacity];
} RDVoice;

static uint32_t streamRate(AudioDeviceID device) {
    AudioObjectPropertyAddress key = {kAudioDevicePropertyStreams, kAudioObjectPropertyScopeOutput, 0};
    AudioStreamID stream = 0;
    UInt32 size = sizeof(stream);
    if (AudioObjectGetPropertyData(device, &key, 0, NULL, &size, &stream) != noErr || !stream) return 0;
    key.mSelector = kAudioStreamPropertyVirtualFormat;
    key.mScope = kAudioObjectPropertyScopeGlobal;
    AudioStreamBasicDescription format = {0};
    size = sizeof(format);
    if (AudioObjectGetPropertyData(stream, &key, 0, NULL, &size, &format) != noErr
        || format.mFormatID != kAudioFormatLinearPCM
        || !(format.mFormatFlags & kAudioFormatFlagIsFloat)
        || (format.mFormatFlags & kAudioFormatFlagIsBigEndian)
        || format.mBitsPerChannel != 32 || format.mChannelsPerFrame != 2
        || !(format.mSampleRate >= 16000 && format.mSampleRate <= 192000)) return 0;
    return (uint32_t)format.mSampleRate;
}

static OSStatus render(AudioDeviceID device, const AudioTimeStamp *now, const AudioBufferList *input,
                       const AudioTimeStamp *inputTime, AudioBufferList *output,
                       const AudioTimeStamp *outputTime, void *context) {
    RDVoice *voice = context;
    if (!output) return noErr;
    for (uint32_t b = 0; b < output->mNumberBuffers; ++b) {
        AudioBuffer buffer = output->mBuffers[b];
        if (buffer.mData) memset(buffer.mData, 0, buffer.mDataByteSize);
    }
    if (atomic_load(&voice->closing)) return noErr;
    uint32_t n = output->mNumberBuffers;
    if (device != voice->device || (n != 1 && n != 2)) {
        atomic_store(&voice->failed, true);
        return noErr;
    }
    uint32_t channels = 2 / n;
    uint32_t frames = output->mBuffers[0].mDataByteSize / (channels * sizeof(float));
    for (uint32_t b = 0; b < n; ++b) {
        AudioBuffer buffer = output->mBuffers[b];
        if (!buffer.mData || buffer.mNumberChannels != channels ||
            buffer.mDataByteSize != frames * channels * sizeof(float)) {
            atomic_store(&voice->failed, true);
            return noErr;
        }
    }
    uint32_t read = atomic_load_explicit(&voice->read, memory_order_relaxed);
    uint32_t write = atomic_load_explicit(&voice->write, memory_order_acquire);
    frames = MIN(frames, write - read);
    for (uint32_t frame = 0; frame < frames; ++frame) {
        float x = voice->fifo[(read + frame) % Capacity];
        for (uint32_t b = 0; b < n; ++b) {
            float *out = output->mBuffers[b].mData;
            for (uint32_t c = 0; c < channels; ++c) out[frame * channels + c] = x;
        }
    }
    atomic_store_explicit(&voice->read, read + frames, memory_order_release);
    return noErr;
}

void rd_sky_audio_stop(void *context) {
    RDVoice *voice = context;
    atomic_store(&voice->closing, true);
    AudioDeviceStop(voice->device, voice->proc);
    // Never free callback memory while HAL might still reference it.
    OSStatus status = AudioDeviceDestroyIOProcID(voice->device, voice->proc);
    if (status == noErr || status == kAudioHardwareBadDeviceError) {
        memset_s(voice, sizeof(*voice), 0, sizeof(*voice));
        free(voice);
    }
}

void *rd_sky_audio_start(void) {
    AudioDeviceID device = blackHole();
    if (!device) return NULL;
    uint32_t rate = streamRate(device);
    if (!rate) return NULL;
    RDVoice *voice = calloc(1, sizeof(RDVoice));
    if (!voice) return NULL;
    voice->device = device;
    voice->sampleRate = rate;
    if (AudioDeviceCreateIOProcID(device, render, voice, &voice->proc) != noErr) {
        free(voice);
        return NULL;
    }
    if (blackHole() != device || AudioDeviceStart(device, voice->proc) != noErr) {
        rd_sky_audio_stop(voice);
        return NULL;
    }
    return voice;
}

// Resample mono S16LE into the HAL's actual rate, carrying fractional phase
// across chunks. Reject backlog instead of accumulating delayed instructions.
static bool enqueue(RDVoice *voice, const uint8_t *data, size_t len) {
    if (!data || !len || len > 8000 || len % 2) return false;
    uint32_t write = atomic_load_explicit(&voice->write, memory_order_relaxed);
    uint32_t read = atomic_load_explicit(&voice->read, memory_order_acquire);
    uint32_t rate = voice->sampleRate;
    uint32_t need = ((uint32_t)(len / 2) * rate + 15999) / 16000;
    if (write - read + need > MIN(Capacity, rate * 3 / 4)) return false;
    for (size_t i = 0; i < len; i += 2) {
        int16_t sample = (int16_t)(data[i] | ((uint16_t)data[i+1] << 8));
        float x = sample / 32768.0f;
        while (voice->phase < rate) {
            float fraction = (float)voice->phase / rate;
            voice->fifo[write++ % Capacity] = voice->previous + fraction * (x - voice->previous);
            voice->phase += 16000;
        }
        voice->phase -= rate;
        voice->previous = x;
    }
    atomic_store_explicit(&voice->write, write, memory_order_release);
    return true;
}

bool rd_sky_audio_write(void *context, const uint8_t *data, size_t len) {
    RDVoice *voice = context;
    if (atomic_load(&voice->failed) || atomic_load(&voice->closing)
        || blackHole() != voice->device || streamRate(voice->device) != voice->sampleRate) return false;
    return enqueue(voice, data, len);
}

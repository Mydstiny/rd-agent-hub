// In-memory HAL fixture. No audio device, GUI action or real microphone.
#include "../src/skydive/platform.m"
#include <assert.h>

int main(void) {
    @autoreleasepool {
        assert(isSendLabel(@"Send message"));
        assert(isSendLabel(@"发送"));
        assert(!isSendLabel(@"Send money"));
        assert(!isSendLabel(nil));
        const uint32_t rates[] = {16000, 44100, 48000, 96000, 192000};
        for (size_t i=0; i < sizeof(rates)/sizeof(*rates); i++) {
            RDVoice *voice = calloc(1, sizeof(RDVoice));
            voice->device = 123;
            voice->sampleRate = rates[i];
            uint8_t input[3200];
            for (uint32_t j=0; j < sizeof(input); j+=2) {
                input[j] = 0;
                input[j+1] = 64;
            }
            const uint32_t frames = rates[i]/10;
            float *stereo = malloc((frames+1)*2*sizeof(float));
            AudioBufferList buffers = {.mNumberBuffers=1, .mBuffers={{2,(frames+1)*2*sizeof(float),stereo}}};
            for (int block=0; block<20; block++) {
                assert(enqueue(voice, input, 1010));
                assert(enqueue(voice, input+1010, sizeof(input)-1010));
                assert(voice->write - voice->read == frames);
                assert(render(123,NULL,NULL,NULL,&buffers,NULL,voice)==noErr);
                assert(voice->read == voice->write);
                assert(stereo[frames*2 - 1] == 0.5f && stereo[frames*2 - 2] == 0.5f);
                assert(stereo[frames*2] == 0.f && stereo[frames*2 + 1] == 0.f);
            }
            assert(!enqueue(voice, input, 5));
            for(int n=0;n<10;n++) {
                if (!enqueue(voice,input,sizeof(input))) break;
            }
            assert(!enqueue(voice,input,sizeof(input)));
            assert(render(124,NULL,NULL,NULL,&buffers,NULL,voice)==noErr);
            assert(voice->failed);
            for (uint32_t k=0;k<(frames + 1) * 2;k++) assert(stereo[k] == 0.f);
            free(stereo);
            free(voice);
        }
        puts("PASS: send labels, FIFO split, stereo, underflow, backlog and device mismatch at five sample rates.");
    }
    return 0;
}

//! The bed's compressor and limiter: the math and settings of the two filters
//! the obs repo's scene runs on `Background Audio` ahead of its fader, so a
//! bed sits at the same loudness under either program.

pub const RATE: u32 = 48_000;
pub const CHANNELS: usize = 2;

/// One OBS compressor. Its limiter is the same thing with a slope of one.
struct Stage {
    threshold_db: f32,
    slope: f32,
    attack: f32,
    release: f32,
    env: [f32; CHANNELS],
}

impl Stage {
    fn new(threshold_db: f32, slope: f32, attack_ms: f32, release_ms: f32) -> Self {
        let coefficient = |ms: f32| (-1000.0 / (RATE as f32 * ms)).exp();
        Stage {
            threshold_db,
            slope,
            attack: coefficient(attack_ms),
            release: coefficient(release_ms),
            env: [0.0; CHANNELS],
        }
    }

    /// Both channels take the gain of the louder one, so the image holds still.
    fn run(&mut self, frame: &mut [f32; CHANNELS]) {
        for (env, sample) in self.env.iter_mut().zip(*frame) {
            let level = sample.abs();
            // One bad sample would otherwise stay in the envelope for good.
            if !level.is_finite() {
                continue;
            }
            let hold = if *env < level {
                self.attack
            } else {
                self.release
            };
            *env = level + hold * (*env - level);
        }
        let env_db = 20.0 * self.env[0].max(self.env[1]).log10();
        let gain_db = (self.slope * (self.threshold_db - env_db)).min(0.0);
        let gain = 10f32.powf(gain_db / 20.0);
        for sample in frame {
            *sample *= gain;
        }
    }
}

pub struct Dynamics([Stage; 2]);

impl Default for Dynamics {
    fn default() -> Self {
        Dynamics([
            Stage::new(-18.0, 0.5, 20.0, 250.0), // 2:1
            Stage::new(-3.0, 1.0, 0.001, 60.0),
        ])
    }
}

impl Dynamics {
    /// Process interleaved little-endian f32 stereo in place.
    pub fn process(&mut self, audio: &mut [u8]) {
        let (frames, _) = audio.as_chunks_mut::<{ 4 * CHANNELS }>();
        for bytes in frames {
            let (samples, _) = bytes.as_chunks_mut::<4>();
            let mut frame = [
                f32::from_le_bytes(samples[0]),
                f32::from_le_bytes(samples[1]),
            ];
            for stage in &mut self.0 {
                stage.run(&mut frame);
            }
            for (out, sample) in samples.iter_mut().zip(frame) {
                *out = sample.to_le_bytes();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `level_db` on the left channel and 20 dB less on the right, a second
    /// of it; the output's levels in dB, frame by frame.
    fn play(level_db: f32) -> Vec<[f32; CHANNELS]> {
        let amp = 10f32.powf(level_db / 20.0);
        let mut audio: Vec<u8> = (0..RATE)
            .flat_map(|i| {
                let left = if i / 48 % 2 == 0 { amp } else { -amp };
                [left.to_le_bytes(), (left * 0.1).to_le_bytes()].concat()
            })
            .collect();
        Dynamics::default().process(&mut audio);
        audio
            .chunks_exact(8)
            .map(|f| {
                [&f[..4], &f[4..]]
                    .map(|b| 20.0 * f32::from_le_bytes(b.try_into().unwrap()).abs().log10())
            })
            .collect()
    }

    fn close(got: [f32; CHANNELS], want: f32) {
        let ok = (got[0] - want).abs() < 0.1 && (got[1] - (want - 20.0)).abs() < 0.1;
        assert!(
            ok,
            "{got:?}, want {want} dB on the left and 20 less on the right"
        );
    }

    #[test]
    fn a_quiet_bed_passes_untouched() {
        close(play(-24.0)[47_999], -24.0);
    }

    #[test]
    fn a_loud_bed_settles_halfway_back_to_the_threshold() {
        close(play(-6.0)[47_999], -12.0);
    }

    /// The compressor takes 20 ms to react; the limiter covers that gap.
    #[test]
    fn a_sudden_full_scale_bed_never_passes_the_ceiling() {
        let out = play(0.0);
        close(out[0], -3.0);
        assert!(out.iter().all(|f| f[0] < -2.9));
        close(out[47_999], -9.0);
    }

    #[test]
    fn silence_stays_silent() {
        let mut audio = [0u8; 80];
        Dynamics::default().process(&mut audio);
        assert_eq!(audio, [0u8; 80]);
    }
}

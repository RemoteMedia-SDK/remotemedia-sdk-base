//! Sample-rate conversion of a stream of mono audio, in pieces of any size.
//!
//! Speech models work at 16 to 48 kHz and a phone line at 8. Leaving out
//! samples would fold everything above 4 kHz back into the speech as noise,
//! so a windowed sinc filters it away first.

use std::f64::consts::PI;

/// Zero crossings of the filter on each side: 60 dB down within 600 Hz at
/// 8 kHz, for 3 ms of delay.
const CROSSINGS: f64 = 24.0;
/// Where the filter begins to cut, as a part of the lower Nyquist frequency.
const CUTOFF: f64 = 0.925;
/// Kaiser window shape for 60 dB.
const BETA: f64 = 5.65;
/// Filters kept; positions between samples are rounded to these.
const MAX_PHASES: u64 = 512;

#[derive(Debug)]
pub(crate) struct Resampler {
    pub source_rate: u32,
    /// `source / target`, reduced.
    step: u64,
    denominator: u64,
    /// Input samples the filter reaches to each side.
    half: usize,
    /// One filter per position between two input samples.
    filters: Vec<Vec<f32>>,
    input: Vec<f32>,
    /// Place of the next output in `input`, in `1 / denominator` samples.
    next: u64,
    /// Input and output samples since the start.
    taken: u64,
    given: u64,
}

impl Resampler {
    pub fn new(source_rate: u32, target_rate: u32) -> Self {
        let divisor = gcd(source_rate.max(1), target_rate.max(1));
        let step = u64::from(source_rate.max(1) / divisor);
        let denominator = u64::from(target_rate.max(1) / divisor);
        let ratio = step as f64 / denominator as f64;
        let stretch = ratio.max(1.0);
        let half = (CROSSINGS * stretch).ceil() as usize;
        let cutoff = CUTOFF / stretch;
        let phases = denominator.min(MAX_PHASES);
        let filters = (0..phases)
            .map(|phase| filter(half, cutoff, phase as f64 / phases as f64))
            .collect();
        Self {
            source_rate,
            step,
            denominator,
            half,
            filters,
            // The filter of the first output reaches back before the start.
            input: vec![0.0; half],
            next: half as u64 * denominator,
            taken: 0,
            given: 0,
        }
    }

    /// Outputs that `more` further samples allow.
    pub fn output_len(&self, more: usize) -> usize {
        let reached = (self.input.len() + more).saturating_sub(self.half) as u64;
        (reached * self.denominator)
            .saturating_sub(self.next)
            .div_ceil(self.step) as usize
    }

    /// Convert more of the stream. Its last 3 ms come with what follows, or
    /// with [`Self::finish`].
    pub fn push(&mut self, samples: impl Iterator<Item = f32>) -> Vec<f32> {
        let before = self.input.len();
        self.input.extend(samples);
        self.taken += (self.input.len() - before) as u64;
        self.convert()
    }

    /// The end of the stream: together with this, the output is as long as
    /// the input was.
    pub fn finish(mut self) -> Vec<f32> {
        let whole = (self.taken * self.denominator).div_ceil(self.step);
        let missing = whole.saturating_sub(self.given) as usize;
        self.input.resize(self.input.len() + self.half, 0.0);
        let mut rest = self.convert();
        rest.truncate(missing);
        rest
    }

    fn convert(&mut self) -> Vec<f32> {
        let count = self.output_len(0);
        let phases = self.filters.len() as u64;
        let mut output = Vec::with_capacity(count);
        for _ in 0..count {
            let at = (self.next / self.denominator) as usize;
            let between = self.next % self.denominator;
            let filter = &self.filters[(between * phases / self.denominator) as usize];
            let window = &self.input[at + 1 - self.half..=at + self.half];
            output.push(window.iter().zip(filter).map(|(x, f)| x * f).sum());
            self.next += self.step;
        }
        self.given += count as u64;
        let done = ((self.next / self.denominator) as usize + 1)
            .saturating_sub(self.half)
            .min(self.input.len());
        self.input.drain(..done);
        self.next -= done as u64 * self.denominator;
        output
    }
}

/// The filter for an output `between` (0 to 1) after an input sample, over
/// the samples from `1 - half` to `half` around it.
fn filter(half: usize, cutoff: f64, between: f64) -> Vec<f32> {
    let taps: Vec<f64> = (0..2 * half)
        .map(|tap| {
            let x = tap as f64 + 1.0 - half as f64 - between;
            let edge = 1.0 - (x / half as f64).powi(2);
            let window = bessel_i0(BETA * edge.max(0.0).sqrt()) / bessel_i0(BETA);
            let phase = PI * cutoff * x;
            let sinc = if phase.abs() < 1e-9 {
                1.0
            } else {
                phase.sin() / phase
            };
            sinc * window
        })
        .collect();
    let gain: f64 = taps.iter().sum();
    taps.iter().map(|tap| (tap / gain) as f32).collect()
}

/// Modified Bessel function of the first kind, order 0.
fn bessel_i0(x: f64) -> f64 {
    let mut term = 1.0;
    let mut sum = 1.0;
    for n in 1..40 {
        term *= (x / (2.0 * f64::from(n))).powi(2);
        sum += term;
    }
    sum
}

fn gcd(a: u32, b: u32) -> u32 {
    if b == 0 {
        a
    } else {
        gcd(b, a % b)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tone(rate: u32, hz: f64, samples: usize) -> Vec<f32> {
        (0..samples)
            .map(|n| (2.0 * PI * hz * n as f64 / f64::from(rate)).sin() as f32)
            .collect()
    }

    fn convert(input: &[f32], from: u32, to: u32, piece: usize) -> Vec<f32> {
        let mut resampler = Resampler::new(from, to);
        let mut output = Vec::new();
        for piece in input.chunks(piece) {
            let expected = resampler.output_len(piece.len());
            let more = resampler.push(piece.iter().copied());
            assert_eq!(more.len(), expected);
            output.extend(more);
        }
        output.extend(resampler.finish());
        output
    }

    fn level(samples: &[f32]) -> f64 {
        let energy: f64 = samples.iter().map(|&x| f64::from(x).powi(2)).sum();
        10.0 * (energy / samples.len() as f64).log10()
    }

    #[test]
    fn keeps_speech_and_removes_what_a_phone_line_cannot_carry() {
        for from in [16_000, 22_050, 24_000, 44_100, 48_000] {
            for hz in [300.0, 1_000.0, 3_300.0] {
                let input = tone(from, hz, from as usize);
                let output = convert(&input, from, 8_000, 480);
                assert_eq!(output.len(), 8_000, "{from}");
                let expected = tone(8_000, hz, 8_000);
                let error: Vec<f32> = output[100..7_900]
                    .iter()
                    .zip(&expected[100..7_900])
                    .map(|(a, b)| a - b)
                    .collect();
                assert!(level(&error) < -50.0, "{from} {hz}: {}", level(&error));
            }
            let output = convert(&tone(from, 5_000.0, from as usize), from, 8_000, 480);
            assert!(level(&output[100..7_900]) < -55.0, "{from}");
        }
    }

    #[test]
    fn the_size_of_the_pieces_does_not_matter() {
        let input = tone(22_050, 700.0, 10_000);
        let whole = convert(&input, 22_050, 8_000, input.len());
        assert_eq!(whole.len(), 3_629);
        assert_eq!(convert(&input, 22_050, 8_000, 1), whole);
        assert_eq!(convert(&input, 22_050, 8_000, 333), whole);
    }

    #[test]
    fn converts_upwards() {
        let output = convert(&tone(8_000, 1_000.0, 8_000), 8_000, 48_000, 160);
        assert_eq!(output.len(), 48_000);
        let expected = tone(48_000, 1_000.0, 48_000);
        let error: Vec<f32> = output[1_000..47_000]
            .iter()
            .zip(&expected[1_000..47_000])
            .map(|(a, b)| a - b)
            .collect();
        assert!(level(&error) < -50.0, "{}", level(&error));
    }
}

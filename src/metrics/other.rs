use crate::proto::Metrics;

#[derive(Default)]
pub struct Sampler;

impl Sampler {
    pub fn read(&mut self, _: &mut Metrics) {}
}

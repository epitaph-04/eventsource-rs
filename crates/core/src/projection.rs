use anyhow::Result;

pub enum ProjectionType {
    Inline,
    Live,
    Asynchronous,
}

pub trait Projection {
    type Event;

    fn name(&self) -> String;
    fn projection_type(&self) -> ProjectionType;
    fn apply(&self, event: Self::Event) -> Result<()>;
}

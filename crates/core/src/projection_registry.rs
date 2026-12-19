use std::sync::Arc;
use crate::ProjectionType;
use crate::projection::ErasedProjection;

type DynProjection = Arc<dyn ErasedProjection>;

#[derive(Clone)]
struct InlineProjection {
    projection: DynProjection,
}

#[derive(Clone)]
struct AsynchronousProjection {
    projection: DynProjection,
}

#[derive(Clone)]
struct LiveProjection {
    projection: DynProjection,
}

#[derive(Clone, Default)]
pub struct ProjectionRegistry {
    inline_projections: Vec<InlineProjection>,
    asynchronous_projections: Vec<AsynchronousProjection>,
    live_projections: Vec<LiveProjection>
}

impl ProjectionRegistry {
    pub fn add_projection(&mut self, projection: impl ErasedProjection + 'static) {
        match projection.projection_type() {
            ProjectionType::Inline => self.inline_projections.push(InlineProjection { projection: Arc::new(projection) }),
            ProjectionType::Asynchronous => self.asynchronous_projections.push(AsynchronousProjection { projection: Arc::new(projection) }),
            ProjectionType::Live => self.live_projections.push(LiveProjection { projection: Arc::new(projection) }),
        }
    }

    pub fn inline_projections(&self) -> impl Iterator<Item = &DynProjection> {
        self.inline_projections.iter().map(|l| &l.projection)
    }

    pub fn asynchronous_projections(&self) -> impl Iterator<Item = &DynProjection> {
        self.asynchronous_projections.iter().map(|l| &l.projection)
    }

    pub fn live_projections(&self) -> impl Iterator<Item = &DynProjection> {
        self.live_projections.iter().map(|l| &l.projection)
    }

    pub fn projections(&self) -> impl Iterator<Item = &DynProjection> {
        self.inline_projections()
            .chain(self.asynchronous_projections())
            .chain(self.live_projections())
    }
}
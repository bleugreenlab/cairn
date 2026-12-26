pub(crate) struct Tally<T> {
    sum: Option<T>,
    complete: bool,
}

impl<T> Default for Tally<T> {
    fn default() -> Self {
        Self {
            sum: None,
            complete: true,
        }
    }
}

impl<T: std::ops::Add<Output = T> + Copy> Tally<T> {
    pub(crate) fn add(&mut self, part: Option<T>) {
        match part {
            Some(part) => self.sum = Some(self.sum.map_or(part, |sum| sum + part)),
            None => self.complete = false,
        }
    }

    pub(crate) fn total(&self) -> Option<T> {
        self.sum.filter(|_| self.complete)
    }
}

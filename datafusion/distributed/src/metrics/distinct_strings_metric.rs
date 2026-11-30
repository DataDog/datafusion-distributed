use datafusion::common::HashSet;
use datafusion::physical_plan::Metric;
use datafusion::physical_plan::metrics::{CustomMetricValue, MetricBuilder, MetricValue};
use std::any::Any;
use std::borrow::Cow;
use std::fmt::{Display, Formatter};
use std::sync::{Arc, Mutex};

/// Extension trait for registering a metric that counts distinct strings.
pub trait DistinctStringsMetricExt {
    /// Registers a new distinct-strings metric.
    fn distinct_strings(self, name: impl Into<Cow<'static, str>>) -> DistinctStringsMetric;
}

impl DistinctStringsMetricExt for MetricBuilder<'_> {
    fn distinct_strings(self, name: impl Into<Cow<'static, str>>) -> DistinctStringsMetric {
        let value = DistinctStringsMetric::default();
        self.build(MetricValue::Custom {
            name: name.into(),
            value: Arc::new(value.clone()),
        });
        value
    }
}

/// A set of strings whose numeric value is its cardinality.
#[derive(Debug, Clone, Default)]
pub struct DistinctStringsMetric {
    values: Arc<Mutex<HashSet<String>>>,
}

impl DistinctStringsMetric {
    /// Creates a metric from an initial set of strings.
    pub fn from_values(values: impl IntoIterator<Item = String>) -> Self {
        Self {
            values: Arc::new(Mutex::new(values.into_iter().collect())),
        }
    }

    pub(crate) fn new_metric(name: impl Into<Cow<'static, str>>) -> (Self, Arc<Metric>) {
        let value = Self::default();
        let metric = Arc::new(Metric::new(
            MetricValue::Custom {
                name: name.into(),
                value: Arc::new(value.clone()),
            },
            None,
        ));
        (value, metric)
    }

    /// Adds a string to the set.
    pub fn insert(&self, value: impl Into<String>) {
        self.values.lock().unwrap().insert(value.into());
    }

    pub(crate) fn remove(&self, value: &str) {
        self.values.lock().unwrap().remove(value);
    }

    /// Returns the distinct strings in deterministic order.
    pub fn values(&self) -> Vec<String> {
        let mut values = self
            .values
            .lock()
            .unwrap()
            .iter()
            .cloned()
            .collect::<Vec<_>>();
        values.sort_unstable();
        values
    }

    /// Returns the number of distinct strings.
    pub fn len(&self) -> usize {
        self.values.lock().unwrap().len()
    }

    /// Returns whether the set is empty.
    pub fn is_empty(&self) -> bool {
        self.values.lock().unwrap().is_empty()
    }
}

impl Display for DistinctStringsMetric {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.len())
    }
}

impl CustomMetricValue for DistinctStringsMetric {
    fn new_empty(&self) -> Arc<dyn CustomMetricValue> {
        Arc::new(Self::default())
    }

    fn aggregate(&self, other: Arc<dyn CustomMetricValue + 'static>) {
        let Some(other) = other.as_any().downcast_ref::<Self>() else {
            return;
        };
        self.values.lock().unwrap().extend(other.values());
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_usize(&self) -> usize {
        self.len()
    }

    fn is_eq(&self, other: &Arc<dyn CustomMetricValue>) -> bool {
        let Some(other) = other.as_any().downcast_ref::<Self>() else {
            return false;
        };
        self.values() == other.values()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::physical_plan::metrics::MetricsSet;

    #[test]
    fn aggregation_unions_distinct_strings() {
        let (first, first_metric) = DistinctStringsMetric::new_metric("num_workers");
        first.insert("worker-a");
        first.insert("worker-b");

        let (second, second_metric) = DistinctStringsMetric::new_metric("num_workers");
        second.insert("worker-b");
        second.insert("worker-c");

        let mut metrics = MetricsSet::new();
        metrics.push(first_metric);
        metrics.push(second_metric);
        let aggregated = metrics.aggregate_by_name();
        let aggregated = aggregated
            .iter()
            .find(|metric| metric.value().name() == "num_workers")
            .unwrap();
        let MetricValue::Custom { value, .. } = aggregated.value() else {
            panic!("expected custom metric");
        };
        let value = value
            .as_any()
            .downcast_ref::<DistinctStringsMetric>()
            .unwrap();

        assert_eq!(value.values(), ["worker-a", "worker-b", "worker-c"]);
        assert_eq!(aggregated.value().as_usize(), 3);
        assert_eq!(aggregated.to_string(), "num_workers=3");
    }
}

use std::collections::{BTreeSet, HashMap};

use connect_core::{
    DesiredHop, HopStatus, SocketEnd, SocketMetrics, SocketSpec, SocketStatus, StreamMetrics,
};

use crate::path::branch_path;

pub fn stream_metrics(
    hops: &[DesiredHop],
    reports: &HashMap<(&str, &str), &HopStatus>,
) -> StreamMetrics {
    let sockets = hops
        .iter()
        .flat_map(|hop| {
            let report = reports
                .get(&(hop.id.as_str(), hop.node_id.as_str()))
                .copied()
                .filter(|report| report.revision == hop.revision());
            hop_sockets(hop, report)
        })
        .collect();
    StreamMetrics { sockets }
}

fn hop_sockets(hop: &DesiredHop, report: Option<&HopStatus>) -> Vec<SocketMetrics> {
    let targets: BTreeSet<(&str, u8)> = hop
        .egresses
        .iter()
        .map(|egress| branch_path(&egress.branch_id))
        .collect();
    let destinations: BTreeSet<&str> = targets
        .iter()
        .map(|(destination, _)| *destination)
        .collect();
    let ingress_target = match (&hop.merge_ingress, destinations.first()) {
        (Some(_), Some(destination)) if destinations.len() == 1 => Some((*destination, 1)),
        (Some(_), _) => None,
        (None, _) if targets.len() == 1 => targets.first().copied(),
        (None, _) => None,
    };
    let merge_target = ingress_target.map(|(destination, _)| (destination, 2));

    let mut sockets = vec![socket(
        hop,
        SocketEnd::Ingress,
        None,
        ingress_target,
        &hop.ingress,
        report.map(|report| &report.ingress),
    )];
    if let Some(merge) = &hop.merge_ingress {
        sockets.push(socket(
            hop,
            SocketEnd::MergeIngress,
            None,
            merge_target,
            merge,
            report.and_then(|report| report.merge_ingress.as_ref()),
        ));
    }
    for egress in &hop.egresses {
        let observed = report.and_then(|report| {
            report
                .egresses
                .iter()
                .find(|reported| reported.branch_id == egress.branch_id)
                .map(|reported| &reported.status)
        });
        sockets.push(socket(
            hop,
            SocketEnd::Egress,
            Some(&egress.branch_id),
            Some(branch_path(&egress.branch_id)),
            &egress.socket,
            observed,
        ));
    }
    sockets
}

fn socket(
    hop: &DesiredHop,
    end: SocketEnd,
    branch: Option<&str>,
    target: Option<(&str, u8)>,
    spec: &SocketSpec,
    observed: Option<&SocketStatus>,
) -> SocketMetrics {
    SocketMetrics {
        node: hop.node_id.clone(),
        hop: hop.id.clone(),
        role: hop.role,
        end,
        branch: branch.map(str::to_owned),
        destination: target.map(|(destination, _)| destination.to_owned()),
        path: target.map(|(_, path)| path),
        kind: spec.kind(),
        condition: observed.map(|status| status.condition),
        resolved: observed.and_then(|status| status.resolved.clone()),
        stats: observed.and_then(|status| status.stats),
    }
}

//! Which qdisc the node's egress has (rm/smooth). The kernel keeps a
//! socket's `SO_MAX_PACING_RATE` (`--send-pacing`) and an earliest
//! departure (`SO_TXTIME`, the edge's paced clients) only under `fq`; under
//! any other qdisc both are accepted and do nothing. That silent no-op is
//! how the pacing of 26 Nov failed to show, so the node reads its root
//! qdiscs over rtnetlink (no privilege) at start and every half minute, and
//! says at start and in `/api/node` whether its egress paces.
//!
//! The egress is each interface with an IPv4 default route
//! (`/proc/net/route`); with none (a private namespace) the loopback. An
//! interface paces when its root qdisc is `fq`, or `mq` whose every child
//! is `fq` (what `tc qdisc replace dev X root fq` and the multiqueue
//! default with `net.core.default_qdisc=fq` give).

use std::collections::HashMap;

/// One egress interface and its root qdisc.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct EgressQdisc {
    pub dev: String,
    /// The root qdisc's kind (`fq`, `mq`, `fq_codel`, `prio`, `noqueue`),
    /// with an `mq`'s children's kinds after a colon (`mq:fq`,
    /// `mq:fq_codel`), "unknown" when the dump had none.
    pub kind: String,
    /// Whether the kernel keeps pacing rates and departure times here.
    pub paces: bool,
}

const RTM_GETQDISC: u16 = 38;
const RTM_NEWQDISC: u16 = 36;
const NLMSG_DONE: u16 = 3;
const NLMSG_ERROR: u16 = 2;
const TCA_KIND: u16 = 1;
const TC_H_ROOT: u32 = 0xFFFF_FFFF;

/// (ifindex, handle, parent, kind) of every qdisc of the namespace.
fn dump() -> std::io::Result<Vec<(i32, u32, u32, String)>> {
    // SAFETY: plain socket calls on an fd this function owns and closes;
    // buffers outlive the calls.
    unsafe {
        let fd = libc::socket(
            libc::AF_NETLINK,
            libc::SOCK_RAW | libc::SOCK_CLOEXEC,
            libc::NETLINK_ROUTE,
        );
        if fd < 0 {
            return Err(std::io::Error::last_os_error());
        }
        let result = dump_on(fd);
        libc::close(fd);
        result
    }
}

unsafe fn dump_on(fd: i32) -> std::io::Result<Vec<(i32, u32, u32, String)>> {
    // nlmsghdr (16) + tcmsg (20).
    let mut request = [0_u8; 36];
    request[0..4].copy_from_slice(&36_u32.to_ne_bytes());
    request[4..6].copy_from_slice(&RTM_GETQDISC.to_ne_bytes());
    let flags = (libc::NLM_F_REQUEST | libc::NLM_F_DUMP) as u16;
    request[6..8].copy_from_slice(&flags.to_ne_bytes());
    request[8..12].copy_from_slice(&1_u32.to_ne_bytes());
    let mut address: libc::sockaddr_nl = std::mem::zeroed();
    address.nl_family = libc::AF_NETLINK as u16;
    let sent = libc::sendto(
        fd,
        request.as_ptr().cast(),
        request.len(),
        0,
        (&address as *const libc::sockaddr_nl).cast(),
        std::mem::size_of::<libc::sockaddr_nl>() as u32,
    );
    if sent < 0 {
        return Err(std::io::Error::last_os_error());
    }
    let mut out = Vec::new();
    let mut buffer = vec![0_u8; 64 * 1024];
    loop {
        let got = libc::recv(fd, buffer.as_mut_ptr().cast(), buffer.len(), 0);
        if got < 0 {
            return Err(std::io::Error::last_os_error());
        }
        let data = &buffer[..got as usize];
        let mut at = 0;
        while at + 16 <= data.len() {
            let len = u32::from_ne_bytes(data[at..at + 4].try_into().unwrap()) as usize;
            let kind = u16::from_ne_bytes(data[at + 4..at + 6].try_into().unwrap());
            if len < 16 || at + len > data.len() {
                return Ok(out);
            }
            match kind {
                NLMSG_DONE => return Ok(out),
                NLMSG_ERROR => {
                    return Err(std::io::Error::other("rtnetlink refused the qdisc dump"))
                }
                RTM_NEWQDISC if len >= 36 => {
                    let message = &data[at + 16..at + len];
                    let ifindex = i32::from_ne_bytes(message[4..8].try_into().unwrap());
                    let handle = u32::from_ne_bytes(message[8..12].try_into().unwrap());
                    let parent = u32::from_ne_bytes(message[12..16].try_into().unwrap());
                    let mut attr = 20;
                    let mut name = String::new();
                    while attr + 4 <= message.len() {
                        let attr_len =
                            usize::from(u16::from_ne_bytes(message[attr..attr + 2].try_into().unwrap()));
                        let attr_type = u16::from_ne_bytes(message[attr + 2..attr + 4].try_into().unwrap());
                        if attr_len < 4 || attr + attr_len > message.len() {
                            break;
                        }
                        if attr_type == TCA_KIND {
                            name = String::from_utf8_lossy(&message[attr + 4..attr + attr_len])
                                .trim_end_matches('\0')
                                .to_owned();
                        }
                        attr += (attr_len + 3) & !3;
                    }
                    out.push((ifindex, handle, parent, name));
                }
                _ => {}
            }
            at += (len + 3) & !3;
        }
    }
}

/// Interfaces with an IPv4 default route.
fn default_route_devices() -> Vec<String> {
    let mut devices = Vec::new();
    if let Ok(table) = std::fs::read_to_string("/proc/net/route") {
        for line in table.lines().skip(1) {
            let fields: Vec<&str> = line.split_whitespace().collect();
            if fields.len() > 2 && fields[1] == "00000000" && !devices.iter().any(|dev| dev == fields[0]) {
                devices.push(fields[0].to_owned());
            }
        }
    }
    devices
}

fn ifindex(dev: &str) -> Option<i32> {
    let name = std::ffi::CString::new(dev).ok()?;
    // SAFETY: a NUL-terminated name.
    let index = unsafe { libc::if_nametoindex(name.as_ptr()) };
    (index > 0).then_some(index as i32)
}

/// The root qdisc of each egress interface.
pub fn egress() -> Vec<EgressQdisc> {
    let mut devices = default_route_devices();
    if devices.is_empty() {
        devices.push("lo".to_owned());
    }
    let qdiscs = dump().unwrap_or_default();
    let mut by_index: HashMap<i32, Vec<&(i32, u32, u32, String)>> = HashMap::new();
    for qdisc in &qdiscs {
        by_index.entry(qdisc.0).or_default().push(qdisc);
    }
    devices
        .into_iter()
        .map(|dev| {
            let found = ifindex(&dev).and_then(|index| by_index.get(&index));
            let root = found.and_then(|list| list.iter().find(|qdisc| qdisc.2 == TC_H_ROOT));
            let (kind, paces) = match (root, found) {
                (Some(root), Some(list)) if root.3 == "mq" => {
                    let major = root.1 & 0xFFFF_0000;
                    let mut children: Vec<&str> = list
                        .iter()
                        .filter(|qdisc| qdisc.2 != TC_H_ROOT && qdisc.2 & 0xFFFF_0000 == major)
                        .map(|qdisc| qdisc.3.as_str())
                        .collect();
                    children.sort_unstable();
                    children.dedup();
                    let paces = !children.is_empty() && children.iter().all(|kind| *kind == "fq");
                    (format!("mq:{}", children.join("+")), paces)
                }
                (Some(root), _) => (root.3.clone(), root.3 == "fq"),
                _ => ("unknown".to_owned(), false),
            };
            EgressQdisc { dev, kind, paces }
        })
        .collect()
}

/// Whether every egress interface paces.
pub fn all_pace(egress: &[EgressQdisc]) -> bool {
    !egress.is_empty() && egress.iter().all(|qdisc| qdisc.paces)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The host's own dump: there is a root qdisc on the loopback (noqueue
    /// at least), and the egress list names each default-route device.
    #[test]
    fn the_root_qdiscs_are_read_without_privilege() {
        let qdiscs = dump().expect("rtnetlink dump");
        assert!(!qdiscs.is_empty(), "no qdisc at all");
        let egress = egress();
        assert!(!egress.is_empty());
        for qdisc in &egress {
            assert_ne!(qdisc.kind, "", "{qdisc:?}");
            assert_eq!(qdisc.paces, qdisc.kind == "fq" || qdisc.kind == "mq:fq", "{qdisc:?}");
        }
    }
}

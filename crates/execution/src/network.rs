use std::net::IpAddr;

#[must_use]
pub fn public_unicast(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(address) => {
            let [a, b, c, _] = address.octets();
            !matches!(
                (a, b, c),
                (0 | 10 | 127 | 224..=255, _, _)
                    | (100, 64..=127, _)
                    | (169, 254, _)
                    | (172, 16..=31, _)
                    | (192, 0, 0 | 2)
                    | (192, 88, 99)
                    | (192, 168, _)
                    | (198, 18 | 19, _)
                    | (198, 51, 100)
                    | (203, 0, 113)
            )
        }
        IpAddr::V6(address) => {
            if let Some(mapped) = address.to_ipv4_mapped() {
                return public_unicast(mapped.into());
            }
            let [a, b, ..] = address.segments();
            (0x2000..=0x3fff).contains(&a)
                && !matches!(
                    (a, b),
                    (0x2001, 0..=0x1ff | 0xdb8) | (0x2002, _) | (0x3fff, 0..=0xfff)
                )
        }
    }
}

#[must_use]
pub fn private_unicast(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(address) => address.is_private() && !matches!(address.octets()[3], 0 | 255),
        IpAddr::V6(address) => address.to_ipv4_mapped().map_or_else(
            || {
                address.is_unique_local()
                    && address.segments() != [0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254]
            },
            |mapped| private_unicast(mapped.into()),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gateway_private_unicast_excludes_control_and_metadata_ranges() {
        for address in ["10.1.2.3", "172.17.0.5", "::ffff:192.168.1.1", "fd01::5"] {
            let ip = address.parse().unwrap();
            assert!(private_unicast(ip));
            assert!(!public_unicast(ip));
        }
        for address in [
            "127.0.0.1",
            "169.254.169.254",
            "::ffff:127.0.0.1",
            "fd00:ec2::254",
        ] {
            let ip = address.parse().unwrap();
            assert!(!private_unicast(ip));
            assert!(!public_unicast(ip));
        }
    }
}

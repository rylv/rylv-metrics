use std::io::IoSlice;

pub struct Transmit<'data> {
    parts: Vec<IoSlice<'data>>,

    #[cfg(target_os = "linux")]
    ancilliary: rustix::net::SendAncillaryBuffer<'data, 'data, 'data>,

    len: u16,
    max_udp_package_size: u16,
}

impl<'data> Transmit<'data> {
    pub fn new(max_udp_package_size: u16) -> Self {
        // A typical DogStatsD line is ~80-120 bytes and uses 4-5 IoSlice parts
        // (metric, value, type, tags, newline). Estimate capacity from packet size.
        let estimated_parts = (max_udp_package_size as usize / 80) * 5;
        let capacity = estimated_parts.max(32);
        Self {
            parts: Vec::with_capacity(capacity),
            #[cfg(target_os = "linux")]
            ancilliary: rustix::net::SendAncillaryBuffer::default(),
            len: 0,
            max_udp_package_size,
        }
    }

    pub const fn enough_space_for(&self, space: u16) -> bool {
        space <= self.max_udp_package_size.saturating_sub(self.len)
    }

    pub fn push(&mut self, part: IoSlice<'data>) {
        debug_assert!(
            u16::try_from(part.len()).is_ok(),
            "IoSlice exceeds u16 capacity"
        );
        #[allow(clippy::cast_possible_truncation)]
        {
            self.len += part.len() as u16;
        }
        self.parts.push(part);
    }

    #[cfg(target_os = "linux")]
    pub fn create_mmsghdr<'s, 'c: 's>(
        &'s mut self,
        dst_addr: &'c rustix::net::SocketAddrAny,
    ) -> rustix::net::MMsgHdr<'s> {
        rustix::net::MMsgHdr::new_with_addr(dst_addr, self.parts.as_slice(), &mut self.ancilliary)
    }

    pub const fn len(&self) -> u16 {
        self.len
    }

    #[cfg(any(target_vendor = "apple", test))]
    pub fn get_iovecs(&self) -> &[std::io::IoSlice<'data>] {
        &self.parts
    }

    pub fn reset(&mut self) {
        self.parts.clear();
        self.len = 0;
    }
}

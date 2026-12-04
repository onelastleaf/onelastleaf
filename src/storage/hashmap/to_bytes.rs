use std::num::NonZero;

pub trait ToBytes {
    fn with_bytes<R>(&self, f: impl FnOnce(&[u8]) -> R) -> R;
}

macro_rules! impl_to_bytes {
    ($($t:ty),*) => {
        $(
            impl ToBytes for $t {
                fn with_bytes<R>(&self, f: impl FnOnce(&[u8]) -> R) -> R {
                    f(&self.to_le_bytes())
                }
            }
        )*
    };
}

impl_to_bytes!(
    u8, u16, u32, u64, u128, usize, i8, i16, i32, i64, i128, isize
);

impl ToBytes for f32 {
    fn with_bytes<R>(&self, f: impl FnOnce(&[u8]) -> R) -> R {
        let value = if *self == 0.0 { 0.0 } else { *self };
        f(&value.to_le_bytes())
    }
}

impl ToBytes for f64 {
    fn with_bytes<R>(&self, f: impl FnOnce(&[u8]) -> R) -> R {
        let value = if *self == 0.0 { 0.0 } else { *self };
        f(&value.to_le_bytes())
    }
}

macro_rules! impl_nonzero_to_bytes {
    ($($t:ty),*) => {
        $(
            impl ToBytes for NonZero<$t> {
                fn with_bytes<R>(&self, f: impl FnOnce(&[u8]) -> R) -> R {
                    self.get().with_bytes(f)
                }
            }
        )*
    };
}

impl_nonzero_to_bytes!(
    u8, u16, u32, u64, u128, usize, i8, i16, i32, i64, i128, isize
);

impl ToBytes for bool {
    fn with_bytes<R>(&self, f: impl FnOnce(&[u8]) -> R) -> R {
        f(&[u8::from(*self)])
    }
}

impl ToBytes for char {
    fn with_bytes<R>(&self, f: impl FnOnce(&[u8]) -> R) -> R {
        (*self as u32).with_bytes(f)
    }
}

impl ToBytes for [u8] {
    fn with_bytes<R>(&self, f: impl FnOnce(&[u8]) -> R) -> R {
        f(self)
    }
}

impl<const N: usize> ToBytes for [u8; N] {
    fn with_bytes<R>(&self, f: impl FnOnce(&[u8]) -> R) -> R {
        self.as_slice().with_bytes(f)
    }
}

// String implementation
impl ToBytes for str {
    fn with_bytes<R>(&self, f: impl FnOnce(&[u8]) -> R) -> R {
        f(self.as_bytes())
    }
}

impl ToBytes for String {
    fn with_bytes<R>(&self, f: impl FnOnce(&[u8]) -> R) -> R {
        f(self.as_bytes())
    }
}

impl<T: ToBytes + ?Sized> ToBytes for &T {
    fn with_bytes<R>(&self, f: impl FnOnce(&[u8]) -> R) -> R {
        T::with_bytes(*self, f)
    }
}

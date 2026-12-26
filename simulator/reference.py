"""Fixed reference data used to generate the fake business. All prices are illustrative."""

# code, name, asset type, monthly interest, monthly fee, max loan-to-value, terms (months), share, risk
PRODUCTS = [
    ("MOTO_TITLE", "Vay theo đăng ký xe máy", "MOTORBIKE", 0.011, 0.025, 0.80, (6, 9, 12), 0.58, 1.0),
    ("CAR_TITLE", "Vay theo đăng ký ô tô", "CAR", 0.011, 0.014, 0.70, (12, 18), 0.10, 0.7),
    ("PHONE", "Cầm điện thoại", "PHONE", 0.011, 0.030, 0.70, (3, 6), 0.17, 1.6),
    ("LAPTOP", "Cầm laptop", "LAPTOP", 0.011, 0.030, 0.65, (3, 6), 0.07, 1.5),
    ("GOLD", "Cầm vàng, trang sức", "GOLD", 0.011, 0.012, 0.85, (3, 6, 12), 0.08, 0.5),
]

# code, asset type, description, starting price (VND), yearly drift, yearly volatility
ASSET_MODELS = [
    ("HONDA_WAVE_ALPHA", "MOTORBIKE", "Honda Wave Alpha", 16_500_000, -0.06, 0.05),
    ("HONDA_VISION", "MOTORBIKE", "Honda Vision", 31_000_000, -0.05, 0.05),
    ("HONDA_AIRBLADE", "MOTORBIKE", "Honda Air Blade", 41_000_000, -0.07, 0.06),
    ("HONDA_SH150", "MOTORBIKE", "Honda SH 150i", 92_000_000, -0.08, 0.07),
    ("YAMAHA_EXCITER", "MOTORBIKE", "Yamaha Exciter 155", 44_000_000, -0.08, 0.06),
    ("TOYOTA_VIOS", "CAR", "Toyota Vios", 410_000_000, -0.09, 0.05),
    ("KIA_MORNING", "CAR", "Kia Morning", 290_000_000, -0.10, 0.05),
    ("HYUNDAI_ACCENT", "CAR", "Hyundai Accent", 420_000_000, -0.10, 0.05),
    ("MAZDA_3", "CAR", "Mazda 3", 550_000_000, -0.11, 0.06),
    ("IPHONE_13", "PHONE", "iPhone 13", 9_800_000, -0.30, 0.10),
    ("IPHONE_15", "PHONE", "iPhone 15", 16_500_000, -0.26, 0.10),
    ("IPHONE_16_PRO", "PHONE", "iPhone 16 Pro", 25_500_000, -0.24, 0.10),
    ("SAMSUNG_S24", "PHONE", "Samsung Galaxy S24", 13_500_000, -0.32, 0.12),
    ("MACBOOK_AIR_M2", "LAPTOP", "MacBook Air M2", 18_000_000, -0.20, 0.08),
    ("MACBOOK_PRO_M3", "LAPTOP", "MacBook Pro M3", 33_000_000, -0.20, 0.08),
    ("DELL_XPS_13", "LAPTOP", "Dell XPS 13", 21_000_000, -0.24, 0.08),
    ("THINKPAD_X1", "LAPTOP", "ThinkPad X1 Carbon", 19_000_000, -0.24, 0.08),
    ("GOLD_SJC_CHI", "GOLD", "Vàng miếng SJC (chỉ)", 11_900_000, 0.18, 0.16),
    ("GOLD_RING_CHI", "GOLD", "Nhẫn trơn 9999 (chỉ)", 11_500_000, 0.18, 0.16),
]

# province, region, share of branches, spellings found in the source system (the first one is clean)
PROVINCES = [
    ("Hà Nội", "Miền Bắc", 0.18, ("Hà Nội", "Ha Noi", "HN", "TP. Hà Nội")),
    ("Hải Phòng", "Miền Bắc", 0.06, ("Hải Phòng", "Hai Phong")),
    ("Bắc Ninh", "Miền Bắc", 0.06, ("Bắc Ninh", "Bac Ninh")),
    ("Quảng Ninh", "Miền Bắc", 0.05, ("Quảng Ninh", "Quang Ninh")),
    ("Thái Nguyên", "Miền Bắc", 0.04, ("Thái Nguyên", "Thai Nguyen")),
    ("Phú Thọ", "Miền Bắc", 0.04, ("Phú Thọ", "Phu Tho")),
    ("Thanh Hóa", "Miền Trung", 0.06, ("Thanh Hóa", "Thanh Hoá", "Thanh Hoa")),
    ("Nghệ An", "Miền Trung", 0.06, ("Nghệ An", "Nghe An")),
    ("Đà Nẵng", "Miền Trung", 0.07, ("Đà Nẵng", "Da Nang", "ĐN")),
    ("Đắk Lắk", "Miền Trung", 0.04, ("Đắk Lắk", "Đắc Lắc", "Dak Lak")),
    ("Hồ Chí Minh", "Miền Nam", 0.20, ("Hồ Chí Minh", "TP.HCM", "TP Hồ Chí Minh", "HCM")),
    ("Đồng Nai", "Miền Nam", 0.07, ("Đồng Nai", "Dong Nai")),
    ("Cần Thơ", "Miền Nam", 0.04, ("Cần Thơ", "Can Tho")),
    ("An Giang", "Miền Nam", 0.03, ("An Giang",)),
]

SURNAMES = ("Nguyễn", "Trần", "Lê", "Phạm", "Hoàng", "Huỳnh", "Phan", "Vũ", "Võ", "Đặng", "Bùi", "Đỗ", "Hồ", "Ngô")
SURNAME_WEIGHTS = (0.36, 0.11, 0.09, 0.07, 0.05, 0.05, 0.05, 0.04, 0.04, 0.03, 0.03, 0.03, 0.03, 0.02)
MIDDLE = {"M": ("Văn", "Hữu", "Đức", "Minh", "Quốc", "Thanh"), "F": ("Thị", "Ngọc", "Thu", "Minh", "Thanh", "Phương")}
GIVEN = {
    "M": ("An", "Bình", "Cường", "Dũng", "Đạt", "Hải", "Hùng", "Huy", "Khánh", "Long", "Nam", "Phong", "Quân", "Sơn",
          "Thắng", "Tuấn", "Việt"),
    "F": ("Anh", "Chi", "Dung", "Giang", "Hà", "Hằng", "Hoa", "Hương", "Lan", "Linh", "Mai", "Nga", "Nhung", "Oanh",
          "Thảo", "Trang", "Yến"),
}
OCCUPATIONS = ("Công nhân", "Tài xế công nghệ", "Kinh doanh tự do", "Nhân viên văn phòng", "Nông dân", "Thợ kỹ thuật",
               "Sinh viên", "Khác")
STREETS = ("Lê Lợi", "Trần Hưng Đạo", "Nguyễn Trãi", "Hai Bà Trưng", "Lý Thường Kiệt", "Quang Trung", "Phan Chu Trinh",
           "Điện Biên Phủ", "Hùng Vương", "Nguyễn Huệ")

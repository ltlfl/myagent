import sys
import os

# 添加项目根目录到Python路径
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from loadmysql import generate_deposit_business
import random

# 模拟客户数据（10个客户）
customer_data = [(f"CUST{i:03d}", f"客户{i}") for i in range(1, 11)]

# 模拟产品数据（3个存款产品）
product_data = [
    ("PROD001", "活期存款", "DEP", "储蓄存款", "1", "1", 0),
    ("PROD002", "定期存款", "DEP", "储蓄存款", "1", "1", 365),
    ("PROD003", "大额存单", "DEP", "储蓄存款", "1", "1", 730)
]

# 设置常量（模拟原代码中的常量）
ACCT_STATUS_MAP = {"01": "正常", "02": "挂失"}
CCY_CD_MAP = ["CNY", "USD", "EUR"]

# 导入fake模块
from faker import Faker
fake = Faker("zh_CN")
from datetime import timedelta

# 生成存款业务数据，10个客户，总共20条记录
deposit_data = generate_deposit_business(customer_data, product_data, count=20)

# 统计每个客户的存款数量
cust_deposit_count = {}
for record in deposit_data:
    cust_no = record[1]
    if cust_no in cust_deposit_count:
        cust_deposit_count[cust_no] += 1
    else:
        cust_deposit_count[cust_no] = 1

# 输出结果
print("客户存款数量统计：")
print("-" * 30)
for cust_no, count in sorted(cust_deposit_count.items()):
    print(f"客户 {cust_no}: {count} 条存款记录")

print("-" * 30)
print(f"总存款记录数: {len(deposit_data)}")
print(f"客户总数: {len(customer_data)}")
print(f"平均每个客户存款记录数: {len(deposit_data) / len(customer_data):.2f}")

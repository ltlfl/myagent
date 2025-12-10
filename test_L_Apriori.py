from utils.L_Apriori import L_Apriori

# 测试用例1：在初始化时传入数据集
print("=== 测试用例1：在初始化时传入数据集 ===")
dataset1 = [['土豆', '尿不湿', '啤酒'], ['巧克力', '牛奶', '土豆', '啤酒'], ['牛奶', '尿不湿', '啤酒'], ['巧克力', '尿不湿', '啤酒'], ['巧克力', '啤酒']]
apriori1 = L_Apriori(dataset1)
L1, supportData1, rules1 = apriori1.Apriori_Algorithm(minSupport=0.5, minConf=0.7)
print("\n频繁项集:", L1)
print("\n支持度数据:", supportData1)
print("\n关联规则:", rules1)

# 测试用例2：在调用时传入数据集
print("\n\n=== 测试用例2：在调用时传入数据集 ===")
dataset2 = [['A', 'B', 'C'], ['B', 'C', 'D'], ['A', 'B'], ['A', 'C', 'D']]
apriori2 = L_Apriori()  # 不传入数据集
L2, supportData2, rules2 = apriori2.Apriori_Algorithm(dataset2, minSupport=0.5, minConf=0.7)
print("\n频繁项集:", L2)
print("\n支持度数据:", supportData2)
print("\n关联规则:", rules2)

print("\n\n=== 测试完成 ===")
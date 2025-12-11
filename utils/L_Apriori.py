

class L_Apriori:
    # 初始化方法，用于接收和存储数据集
    def __init__(self, dataSet=None):
        self.dataSet = dataSet
    
    #1.构建候选1项集C1
    def createC1(self, dataSet):
        c1 =list(set([y for x in dataSet for y in x]))
        c1.sort()
        c2 = [[x] for x in c1]
        return list(map(frozenset, c2))
    
    #将候选集Ck转换为频繁项集Lk
    #D：原始数据集
    #Cn: 候选集项Ck
    #minSupport:支持度的最小值
    def scanD(self, D, Ck, minSupport):
        #候选集计数
        ssCnt = {}
        for tid in D:
            for can in Ck:
                if can.issubset(tid):
                    if can not in ssCnt.keys(): ssCnt[can] = 1
                    else: ssCnt[can] += 1
        #以上统计了 每个候选集在数据集中出现的次数 。

        numItems = float(len(D))# 事务总数
        Lk= []     # 候选集项Cn生成的频繁项集Lk
        supportData = {}    #候选集项Cn的支持度字典

        #计算候选项集的支持度, supportData key:候选项， value:支持度
        for key in ssCnt:
            support = ssCnt[key] / numItems
            if support >= minSupport:
                Lk.append(key)
            supportData[key] = support
        return Lk, supportData

    #连接操作，将频繁Lk-1项集通过拼接转换为候选k项集
    def aprioriGen(self, Lk_1, k):
        Ck = []
        lenLk = len(Lk_1)
        for i in range(lenLk):
            L1_list = list(Lk_1[i])
            L1 = L1_list[:k - 2]
            L1.sort()
            for j in range(i + 1, lenLk):
                #前k-2个项相同时，将两个集合合并
                L2_list = list(Lk_1[j])
                L2 = list(Lk_1[j])[:k - 2]
                L2.sort()
                if L1 == L2:
                    Ck.append(Lk_1[i] | Lk_1[j])
        return Ck

    def apriori(self, dataSet, minSupport = 0.5):
        C1 = self.createC1(dataSet)
        L1, supportData = self.scanD(dataSet, C1, minSupport)#筛选为1项频繁项集L1
        L = [L1]#所有频繁项集的列表，初始包含L1
        k = 2# 从2项开始生成候选集
        while (len(L[k-2]) > 0):
            Lk_1 = L[k-2]
            Ck = self.aprioriGen(Lk_1, k)
            print(f"当前生成的k项候选集C{k}:",Ck)
            Lk, supK = self.scanD(dataSet, Ck, minSupport)
            supportData.update(supK)
            print(f"当前生成的k项频繁项集L{k}:", Lk)
            L.append(Lk)
            k += 1
        return L, supportData

    #生成关联规则
    #L: 频繁项集列表
    #supportData: 包含频繁项集支持数据的字典
    #minConf 最小置信度
    def generateRules(self, L, supportData, minConf=0.7):
        #包含置信度的规则列表
        bigRuleList = []
        #从频繁二项集开始遍历
        for i in range(1, len(L)):
            for freqSet in L[i]: 
                H1 = [frozenset([item]) for item in freqSet] # 拆分项集
                if (i > 1):
                    self.rulesFromConseq(freqSet, H1, supportData, bigRuleList, minConf)
                else:
                    self.calcConf(freqSet, H1, supportData, bigRuleList, minConf)
        return bigRuleList


    # 计算是否满足最小可信度
    def calcConf(self, freqSet, H, supportData, brl, minConf=0.7):
        prunedH = []
        #用每个conseq作为后件
        for conseq in H:
            # 计算置信度
            P_A = supportData[freqSet.difference(conseq)]
            conf = supportData[freqSet] / P_A
            if conf >= minConf:
                print(freqSet - conseq, '-->', conseq, 'conf:', conf)
                # 元组中的三个元素：前件、后件、置信度
                brl.append((freqSet - conseq, conseq, conf))
                prunedH.append(conseq)
        #返回后件列表
        return prunedH


    # 对规则进行评估
    def rulesFromConseq(self, freqSet, H, supportData, brl, minConf=0.7):
        m = len(H[0])
        if (len(freqSet) > (m + 1)):
            Hmp1 = self.aprioriGen(H, m + 1)
        # print(1,H, Hmp1)
            Hmp1 = self.calcConf(freqSet, Hmp1, supportData, brl, minConf)
            if (len(Hmp1) > 0):
                self.rulesFromConseq(freqSet, Hmp1, supportData, brl, minConf)

 
    def Apriori_Algorithm(self, dataset=None, minSupport=None, minConf=None):
        # 如果没有提供数据集，使用类内部存储的数据集
        if dataset is None:
            if self.dataSet is None:
                raise ValueError("No dataset provided")
            dataset = self.dataSet
                
        L, supportData = self.apriori(dataset, minSupport)
        rules = self.generateRules(L, supportData, minConf)
        for e in rules:
            print(e)
        
        # 返回结果，方便在其他文件中使用
        return L, supportData, rules
        
if __name__ == "__main__":
    dataset = [['土豆', '尿不湿', '啤酒'], ['巧克力', '牛奶', '土豆', '啤酒'] , ['牛奶', '尿不湿', '啤酒'], \
                    ['巧克力', '尿不湿', '啤酒'], ['巧克力', '啤酒']]
    apriori = L_Apriori(dataset)
    apriori.Apriori_Algorithm( minSupport=0.5, minConf=0.7)

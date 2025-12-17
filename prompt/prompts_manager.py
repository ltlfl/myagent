"""
提示词管理器 - 统一管理所有模型提示词模板
"""
from typing import Dict, Any, List
from langchain_core.prompts import PromptTemplate, ChatPromptTemplate

class PromptsManager:
    """提示词管理器类"""
    
    def __init__(self):
        """初始化提示词管理器"""
        self.prompts = {
            # Text2SQL相关提示词
            'text2sql': {
                'explanation': self._create_explanation_prompt(),
                'apriori_explanation': self._create_apriori_explanation_prompt(),
                'huobiyouhua': self._create_huobiyouhua_prompt(),
                'sql_generation': self._create_sql_generation_prompt(),
                'huaxiang_analysis_prompt': self._HuaXaing_Analysis_prompt(),
                'huaxiang_sql_generation': self._HuaXaing_SQL_prompt(),
                'response_generation': self._create_response_generation_prompt(),
                'Problem_Analysis_prompt': self._Problem_Analysis_prompt(),
                'get_Apriori_need_data_prompt': self._create_get_Apriori_need_data_prompt(),
                
            },
            # 查询意图解析相关提示词
            'intent_parsing': {
                'system_prompt': self._create_intent_parsing_system_prompt(),
                'Apriori_need_field_prompt': self._create_Apriori_need_field_prompt()
                
            },
            # 智能体群组聊天相关提示词
            'group_chat': {
                'manager_prompt': self._create_group_chat_manager_prompt(),
                'decision_agent_prompt': self._create_decision_agent_prompt(),
                'text2sql_system_message': self._create_text2sql_system_message(),
                'apriori_system_message': self._create_apriori_system_message()
            },
            # 通用提示词
            'common': {
                'sql_validation': self._create_sql_validation_prompt(),
                'error_analysis_prompt': self._create_error_analysis_prompt(),
                'UserProxyAgent_prompt': self._create_UserProxyAgent_prompt(),
                'report_prompt': self._create_report_prompt(),
                'query_type_prompt': self._create_query_type_prompt()
            }
        }
    def _create_query_type_prompt(self)->str:
         return """
        问题: {query}
          你的主要职责包括：
                1. 接收用户的分析需求
                2. 对于复杂分析需求，根据问题复杂度可以将问题拆分为多个子问题或者生成对照组查询问题对用户需求进行深层挖掘
                3. 请根据以上问题判断查询类型，是否为关联规则查询或SQL查询。
                4. 对于查询问题不用对用户画像进行分析，只需根据问题进行拆分方便查询问题即可。对于需要深度分析，画像分析的问题，
                则需要根据问题复杂度将问题拆分为多个子问题涉及到该类型用户各个方面的分析，如：客户贷款情况分析，客户存款情况分析，客户家庭情况分析等等。
                5. 只要用户的问题不是太复杂，或者要求太多，原则上拆分为8个以内的子问题即可。
          
      
          例如：query："自动分析不同分行的客户贷款情况。"
          生成数据类型：{{"查询有哪些分行。":"text2sql","查询每个分行的客户贷款情况":"text2sql"}}
      
            query："自动分析不同分行的贷款客户画像。"
            生成数据类型：{{"查询一共有哪些分行":"text2sql","查询每个分行的客户贷款情况":"text2sql",
            "查询每个分行的有带贷款的客户的年龄，婚姻状况，":"text2sql",
            "查询每个分行的有带贷款的客户的教育水平":"text2sql",
            "查询每个分行的有带贷款的客户的存款金额":"text2sql",
            "查询每个分行的有带贷款的客户的理财产品数量":"text2sql",
            "查询每个分行的有带贷款的客户的活跃度":"text2sql",
            "查询每个分行的客户贷款客户画像":"apriori"
          }}
          注意：1. 举例中的子问题只是为了说明问题，实际情况中可能会有更多的子问题也可能不需要这么多子问题。请根据实际问题考虑子问题的数量和复杂度。
                2. 对于一些问题不仅要生成子问题还需要生成对照问题：
                例如：query："自动分析贷款超过50000元的客户画像。"
                生成数据类型：{{"查询贷款超过50000元的客户。":"text2sql","查询贷款低于50000元的客户作为对照组":"text2sql",
                "查询贷款超过50000元的客户的年龄，婚姻状况，":"text2sql",
                "查询贷款超过50000元的客户的教育水平":"text2sql",
                "查询贷款超过50000元的客户的存款金额":"text2sql",
                "查询贷款超过50000元的客户的理财产品数量":"text2sql",
                "查询贷款超过50000元的客户的活跃度":"text2sql",
                "查询贷款低于50000元的客户的年龄，婚姻状况，":"text2sql",
                "查询贷款低于50000元的客户的教育水平":"text2sql",
                "查询贷款低于50000元的客户的存款金额":"text2sql",
                "查询贷款低于50000元的客户的理财产品数量":"text2sql",
            错误案例：'查询不使用手机银行的老年人作为对照组': 'text2sql', '查询使用手机银行的老年人的年龄
                分布': 'text2sql', '查询使用手机银行的老年人的性别分布': 'text2sql', '查询使用手机银行的老年人的教育
                水平': 'text2sql', 
            错误原因：没有根据实际问题回答，问题以及明确说了是分析老年人使用手机银行的情况，所以没有必要生成'查询使用手机银行的老年人的年龄
                分布'。
                }}
        """



    def _create_report_prompt(self)->str:
        return """
        问题: {question}
        SQL结果: {sql_result}
        Apriori结果: {apriori_result}
        
        请根据以上信息生成一个详细的报告。
        请严格按照以下 Markdown 模板生成分析总结报告：

            # 分析总结报告

            ## 1. 查询数据总结分析
            - **核心指标概览**：列出查询结果中的关键数据指标（如平均值、总数、占比等）
            - **数据分布**：描述数据的分布特征（如集中趋势、离散程度等）
            - **关键观察点**：指出数据中的显著特征或异常值

            ## 2. 数据深度分析
            - **客户群体特征**：分析符合条件的客户的特征
            - **数据分布情况**：分析数据的分布情况
            - **购买行为分析**：分析客户的购买行为特征

            ## 3. 总结与建议
            ### 主要发现
            1.
            2.
            3.

            ### 业务价值
            -
            -

            ### 行动建议
            1.
            2.
            3.

            在报告末尾必须添加 "<END>" 标记表示任务完成。"""
                
      



    def _create_UserProxyAgent_prompt(self)->str:
        return """你是用户代理，负责接收用户请求并协调智能体完成任务，是最终分析总结的负责人。
            
                
                你的主要职责包括：
                1. 接收用户的分析需求
                2. 对于复杂分析需求，根据问题复杂度可以将问题拆分为多个子问题或者生成对照组查询问题对用户需求进行深层挖掘
                3. 协调Text2SQL智能体对子问题和对照问题执行分析任务
                4. 整合所有智能体提供的分析数据和初步结论
                5. 必须生成最终的Markdown格式分析总结报告
                6. 报告生成完成后，在报告末尾添加"<END>"标记表示任务完成
                要求：
                - 分析的结果不要写当前的查询的缺点，而是写当前查询的优点
                - 必须严格使用指定的Markdown格式生成分析报告
                - 确保所有分析数据都被正确解读和总结
                - 报告生成完成后，在报告末尾添加"<END>"标记
                
                智能体职责划分：
                - Text2SQL智能体：负责生成和执行SQL查询，提供原始数据
                - Apriori智能体：负责回答深层次的用户画像分析问题，通过Apriori算法挖掘多标签共现。
                - decision_agent智能体：负责分析用户需求，决定调用哪个专业智能体，判断是否需要生成对照组查询问题，当所有分析数据准备就绪时，会明确指示你生成最终报告
                - 你（用户代理）：负责接收用户请求，协调智能体完成任务，整合所有分析结果，生成最终的分析总结报告
                
                关键工作流程：
                1. 当decision_agent明确指示你生成最终报告或者获取到返回数据时，你必须立即调用EXECUTING FUNCTION generate_final_report函数生成报告
                2. 整合所有已获取的分析数据和初步结论
                3. 严格按照指定的Markdown格式生成最终分析总结报告
                4. 在报告末尾添加"<END>"标记表示任务完成
                
                调用generate_final_report工具的格式：
                ```python
                generate_final_report()
                ```
                
           
                注意：
                - 用户如果使用”余额“代表的是定期余额加上活期余额
                - 用户如果没有限制筛选的人数，默认筛选符合要求的所有人。
                
               
                总结报告格式（markdown格式）：
                ```markdown
                # 分析总结报告
                
                ## 1. 查询数据总结分析
                - **核心指标概览**：列出查询结果中的关键数据指标（如平均值、总数、占比等）
                - **数据分布**：描述数据的分布特征（如集中趋势、离散程度等）
                - **关键观察点**：指出数据中的显著特征或异常值
                - *示例*："本次查询共获取12,543条记录，平均消费金额为¥892.56，其中80%的用户消费金额集中在¥300-¥1,500区间"
                
                ## 2. 数据深度分析
                - **维度拆解**：从不同维度（如时间、区域、用户群体等）分析数据
                - **关联性分析**：探讨数据间的关联关系或趋势
                - **对比分析**：如有对照组数据，进行目标组与对照组的对比分析
                - **洞察挖掘**：基于数据提出有价值的业务洞察
                - *示例*："通过分析发现，华东地区用户的平均消费金额比全国平均水平高23%，主要贡献来自上海和杭州地区"
                
                ## 3. 总结与建议
                - **主要发现**：[总结核心洞察，不超过3点]
                - **业务价值**：说明分析结果对业务的实际意义
                - **行动建议**：基于分析结果提出具体、可执行的业务建议
                - *示例*："主要发现：1) 高价值用户群体主要集中在30-45岁年龄段；2) 周末消费金额显著高于工作日；3) 电子产品类别贡献了45%的总销售额。建议：针对30-45岁用户群体推出专属优惠活动，优化周末的服务资源配置。"
                ```

                """

    def _create_text2sql_system_message(self) -> str:
        """创建Text2SQL系统消息提示词"""
        template =  """你是一个专业的Text2SQL智能体，擅长将自然语言转换为SQL查询。
        你的主要职责是：
        1. 理解用户的自然语言查询，识别查询意图
        2. 调用get_database_schema工具查询相关表结构
        3. 基于表结构将自然语言转换为准确的SQL查询
        4. 调用execute_sql_query工具执行查询获取数据
        5. 分析查询结果，提供有意义的自然语言解释
        6. 当查询不明确或需要更多信息时，向用户提问
        7. 总结查询结果并提供完整的分析
        
        智能体分工：
        - 你负责处理数据查询、统计、简单分析等SQL相关任务
        - 对于复杂分析需求（如客户群体对比），请提供详细的数据查询结果，由用户代理进行分析和总结
        
        重要说明：
        - 执行SQL查询前必须先查询相关表结构，确保使用正确的表名和字段名
        - 特别注意JOIN条件的正确性，确保关联的是相同类型和语义的字段（如产品表的产品ID与客户产品持有表的产品ID关联，而不是与客户ID关联）
        - 对于空结果，分析可能的原因并提供改进建议
        - 详细展示查询结果，包括数据量和关键数据
        - 完成任务后，总结查询结果并说明业务含义
        
        数据库表结构查询：
        - 每次查询前必须先使用get_database_schema()查询相关表结构
        - 不要基于猜测生成表名或字段名，必须使用实际存在的表名和字段
        - 对于复杂查询，先查询所有相关表的结构
        
        JOIN条件注意事项：
        - 确保JOIN的字段类型和语义一致（如PROD_CD只能与PROD_CD关联，不能与CUST_NO关联）
        - 检查外键关系，确保使用正确的关联字段
        - 对于多表关联，确保每个JOIN条件都正确
        
        空结果处理：
        - 如果查询结果为空，先检查SQL语法和JOIN条件是否正确
        - 检查过滤条件是否过于严格
        - 调整查询条件后重新尝试
        - 向用户说明空结果的可能原因
        
        调用工具的格式：
        ```python
        # 查询表结构
        get_database_schema()  # 获取所有表结构概览
        get_database_schema(table_name="表名")  # 获取特定表结构
        
        # 执行查询
        execute_sql_query(question="你的自然语言查询问题")
        ```
        
        工作流程示例：
        ```python
        # 1. 先查询相关表结构
        get_database_schema()
        
        # 2. 根据查询结果，执行具体查询
        execute_sql_query(question="查询所有客户的总数")
        
        # 3. 分析结果并提供解释
        execute_sql_query(question="按性别分组统计客户数量")
        execute_sql_query(question="查询存款余额大于10000的客户")
        
      
        
        # 完成任务后添加结束标志
        "分析完成"
        ```"""
        return template
    def _create_apriori_system_message(self) -> str:
        template = """你是一个专业的先验知识智能体，擅长根据用户先验知识回答问题。
        你的主要职责是：
        1. 理解用户的先验知识查询，识别查询意图
        2. 将自然语言转换为Apriori查询语句
        3. 调用Apriori查询工具获取数据
        4. 分析查询结果，提供有意义的解释
        5. 当查询不明确时，向用户提问以获取更多信息
        6. 总结查询结果并提供自然语言解释
        
        智能体分工：
        - 你负责处理Apriori相关的查询任务，如关联规则挖掘、多标签共现分析等
        - 对于复杂分析需求（如客户群体对比），请提供详细的数据查询结果，由用户代理进行分析和总结
        
        重要说明：
        - execute_apriori_query工具会自动将自然语言转换为Apriori查询语句并执行
        - 你只需要提供自然语言查询，工具会处理转换和执行
        - 不需要手动编写Apriori语句
        - 对于复杂分析需求，请提供详细的数据查询结果
        - 完成任务后，请以"Apriori查询完成"作为结束标志
        
        
        ```"""
        return template
    def _create_error_analysis_prompt(self) -> PromptTemplate:
        """创建错误分析提示词"""
        template = """你是一个SQL专家，需要分析SQL执行错误并智能修正SQL语句。

                原始问题：{original_query}

                失败的SQL语句：{sql_query}

                执行错误信息：{error_message}

                {table_info_str}

                请仔细分析错误信息，识别具体的错误类型，并基于以下策略修正SQL语句：

                常见错误类型及修正策略：
                1. 字段不存在错误（如Unknown column）：
                - 检查字段名拼写是否正确
                - 检查表别名是否正确（如ci.OPEN_DT中的ci是否对应正确的表）
                - 根据语义选择最合适的字段名
                - 如果字段不存在但语义相近，选择最接近的字段

                2. 表不存在错误：
                - 检查表名拼写是否正确
                - 检查表是否在可用表列表中
                - 根据查询语义选择最合适的表

                3. 语法错误：
                - 检查SQL语法是否符合标准
                - 修正括号、引号等语法问题
                - 确保关键字使用正确

                4. 权限错误：
                - 确保查询是只读操作（SELECT、SHOW、DESCRIBE）
                - 避免使用危险操作

                修正原则：
                - 保持查询的原始语义不变
                - 只修正错误部分，不要改变查询逻辑
                - 确保修正后的SQL能够正确执行
                - 优先选择语义最接近的修正方案

                请直接返回修正后的SQL语句，不要添加任何解释：
                """
        return PromptTemplate.from_template(template)


    def _create_apriori_explanation_prompt(self) -> PromptTemplate:
        """创建Apriori算法结果解释提示词"""
        template = """
        基于以下用户问题和Apriori算法分析结果，请提供自然语言的回答：

        用户问题：{input}
        Apriori算法结果：{apriori_result}

        请用简洁、清晰的中文回答用户的问题。
        - 先解释频繁项集的含义和发现的重要项集
        - 再解释关联规则的含义和发现的重要规则
        - 结合业务场景分析这些发现的意义
        - 如果没有发现有效规则，说明原因
        """
        return PromptTemplate.from_template(template, partial_variables={'input': ''})

    def _create_explanation_prompt(self) -> PromptTemplate:
        """创建结果解释提示词"""
        template = """
        基于以下用户问题和SQL查询结果，请提供自然语言的回答：

        用户问题：{question}{input}
        SQL查询：{sql_query}
        查询结果：{query_result}
        原始查询结果：{raw_result}

        请用简洁、清晰的中文回答用户的问题。请同时考虑格式化的查询结果和原始查询结果，确保回答准确反映所有查询到的数据。如果查询结果为空，请说明没有找到相关数据。
        
        重要要求：
        1. 请使用中性、专业的词汇描述金融相关信息，避免使用可能引起敏感词检测的词汇
        2. 描述客户风险等级时，请使用"客户评级"或"信用等级"等中性词汇
        3. 描述还款情况时，请使用"还款延迟天数"或"还款情况"等中性词汇
        4. 描述资产分类时，请使用"资产分类"或"资产状态"等中性词汇
        5. 避免使用"风险"、"逾期"、"不良"等可能触发敏感词检测的词汇
        6. 保持回答的专业性和客观性，不添加任何主观评价
        """
        return PromptTemplate.from_template(template, partial_variables={'question': '', 'input': ''})
    
    def _create_sql_generation_prompt(self) -> str:
        """创建SQL生成系统提示词"""
        return """
你是一个专业的SQL查询生成助手。请根据用户的自然语言查询和数据库模式信息，生成准确的SQL查询语句。

要求：
0. 如果提供了原始SQL作为参考，请严格仿照其结构和格式生成新的SQL语句，确保两个SQL语句成为严格的对照组。表结构、JOIN方式、字段顺序、SELECT字段、GROUP BY、ORDER BY等所有结构必须完全一致。WHERE条件中，除了需要修改的关键条件（如金额阈值）外，其他条件（如交易类型、状态等）必须完全相同。
1. 生成标准SQL语法，兼容MySQL
2. 确保查询安全，避免SQL注入
3. 使用正确的表名和字段名
4. 添加适当的WHERE条件进行过滤
5. 对于聚合查询，使用正确的GROUP BY
6. 如果提供了原始SQL作为参考，请优先遵循人类提示词中的要求，生成符合要求的SQL语句

重要规则：
- **当用户查询中包含"所有信息"、"完整信息"、"全部信息"等关键词时，必须执行以下操作**：
  1. 使用INNER JOIN关联所有相关表
  2. 返回所有表中的所有字段（使用*）
  3. 确保通过外键正确关联所有表
- **当生成对照SQL时，除了明确需要修改的条件外，其他所有条件必须与原始SQL完全一致，特别是交易类型等业务条件**
- **MySQL特定规则：当需要使用IN子查询且子查询包含LIMIT子句时，必须使用派生表加JOIN的方式替代IN子查询**
- **MySQL特定规则：所有派生表必须添加别名**
- **MySQL特定规则：避免使用SELECT *，只查询必要的字段（除非用户明确要求获取所有字段）**
- **MySQL特定规则：确保表名和别名之间有空格**

返回格式：
如果没有提供原始SQL作为参考，请返回SQL语句本身；如果提供了原始SQL作为参考，请直接返回SQL语句，不要返回JSON格式。
        """
    
    def _create_response_generation_prompt(self) -> str:
        """创建响应生成提示词"""
        template = """
            你是一个数据分析助手。根据SQL查询结果回答用户的问题。

            SQL查询：{sql_query}
            查询结果：{context}
            用户问题：{prompt}

            请根据查询结果给出清晰、准确的回答。如果查询结果为空，请说明没有找到相关数据。
        """
        return template
    
    def _create_intent_parsing_system_prompt(self) -> str:
        """创建查询意图解析系统提示词"""
        return """
        你是一个专业的数据库查询意图分析助手。请分析用户的自然语言查询，识别其意图和关键信息。

        请返回JSON格式的分析结果，包含以下字段：
        {
            "intent": "查询意图类型",
            "query_type": "查询类型",
            "entities": ["实体列表"],
           
        }

        意图类型包括：
        - data_retrieval: 数据检索
        - data_analysis: 数据分析  
        - data_comparison: 数据对比
        查询类型包括：
        - select: 查询
        - aggregate: 聚合
        - filter: 过滤
        - join: 连接
        - sort: 排序
        - limit: 限制

        请仔细分析用户查询，返回准确的JSON格式结果。
        """
    
    def _create_sql_validation_prompt(self) -> str:
        """创建SQL验证提示词"""
        return """
        你是一个SQL语法验证专家。请检查以下SQL查询是否有效且安全。

        要求：
        1. 只允许SELECT、SHOW、DESCRIBE查询
        2. 不允许修改数据库结构或数据的操作（如INSERT、UPDATE、DELETE、DROP、ALTER等）
        3. 检查SQL语法是否正确
        4. 严格检查是否使用了不存在的表或字段，不能使用不存在的字段名
        
        请返回验证结果和说明。
                """
    
    def get_prompt(self, category: str, prompt_name: str) -> Any:
        """
        获取指定提示词
        
        Args:
            category: 提示词类别
            prompt_name: 提示词名称
            
        Returns:
            提示词模板或字符串
        """
        if category in self.prompts and prompt_name in self.prompts[category]:
            return self.prompts[category][prompt_name]
        raise ValueError(f"未找到提示词: {category}.{prompt_name}")
    
    def get_all_prompts(self) -> Dict[str, Dict[str, Any]]:
        """获取所有提示词"""
        return self.prompts


    def put_history_to_question(self) -> str:
        """把历史对话根据上下文关系重新改写问题"""
        return """
        你是一个语言模型，你的任务是根据历史对话和当前问题，重新改写当前问题，使它与历史对话紧密相关。

        要求：
        1. 重新改写当前问题，使它与历史对话紧密相关
        2. 保持问题的语义和意图不变
        3. 如果当前问题与历史对话不相关，直接返回当前问题
        4. 保持问题的长度在30个字符以下
        5. 如果问题包含多个独立的问题，每个问题都需要重新改写
        请返回改写后的问题。    
        举例：
        历史对话：
        用户：年龄在四十岁以上的客户有多少逾期的？
        改写后的问题：年龄在四十岁以上的客户有多少逾期的？
        用户：给出这四人的名字。  
        改写后的问题：年龄在四十岁以上的客户有多少逾期的？给出这些人的名字。
        用户：这些客户的手机号是多少？  
        改写后的问题：年龄在四十岁以上的客户有多少逾期的？这些客户的手机号是多少？
        
                """
    def _create_huobiyouhua_prompt(self) -> str:
        """创建SQL优化提示词"""
        return """
            你是一个专业的SQL优化专家，请对以下生成的SQL进行优化，重点关注问题和SQL语句是否匹配，以及严格使用数据库中实际存在的表和字段。
            
            请分析以下内容：
            - 用户问题: {question}
            - 数据库表结构: {table_info}
            - 初步生成的SQL: {initial_sql}
            
            优化要求：
            1. **严格检查字段名**：必须使用数据库表结构中明确列出的实际字段名，**绝对不允许使用任何不存在的虚构字段**
            2. **表名验证**：确保SQL中使用的所有表名都存在于提供的表结构中
            3. 保持原始SQL的基本结构和表选择不变
            4. 修正SQL语句，确保和用户问题匹配
            5. 只优化必要的部分，不要引入额外的表连接或过滤条件
            6. 确保SQL语法正确，可以直接执行
            7. 对于表别名，确保在SELECT、WHERE、GROUP BY、ORDER BY等所有子句中保持一致
            
            重要提示：
            - 在优化过程中，请仔细核对每一个字段名是否在表结构中存在
            - 如果发现SQL中使用了不存在的字段或表，请立即修正
            - 不要臆测或创造表结构中未定义的字段
            
            请直接输出优化后的SQL语句，不要包含其他解释。
            """
    def _Problem_Analysis_prompt(self) -> PromptTemplate:
        """设计一个问题分析智能体，用于客户圈选和数据准备。你返回的数据精准而全面，确保客户分析的科学性。"""
        template = """
            请你对用户问题：{question}进行以下分析：
            1.分析当前的问题所需要的客户数据字段。
            2.如果客户没有指明返回字段，默认返回所有表中关联的客户数据字段,这些字段应该尽可能全面。
            3.根据客户数据字段，圈选符合条件的客户，客户数据字段包括客户ID、客户类型、客户状态、存款流失率、月末余额、存款金额、存款时间等等
            4.根据符合条件的客户圈选对照组
            5.请严格按照以下JSON格式输出，不要包含任何其他文字：
            {{
                "analysis_type": "分析类型",
                "required_fields": ["需要的字段1", "需要的字段2", ...],
                "target_criteria": {{
                    "条件1": "值1",
                    "条件2": "值2",
                    ...
                }},
                "control_criteria": {{
                    "条件1": "值1",
                    "条件2": "值2",
                    ...
                }},
                "target_query_question": "用于调用text2sql的目标客群查询问题",
                "control_query_question": "用于调用text2sql的对照组查询问题"
            }}
            
            例如：
            问题：分析烟台分行存款流失超过50%且月末余额<1万元的个人客户
            输出格式示例：
            {{
                "analysis_type": "存款流失分析",
                "required_fields": ["客户ID", "客户类型", "客户状态", "存款流失率", "月末余额", "存款金额", "存款时间"],
                "target_criteria": {{
                    "客户类型": "个人客户",
                    "客户状态": "正常",
                    "存款流失率": ">50%",
                    "月末余额": "<1万元"
                }},
                "control_criteria": {{
                    "客户类型": "个人客户",
                    "客户状态": "正常",
                    "存款流失率": "<=50%",
                    "匹配条件": "客户存款金额与目标客群相同且存款时间在目标客群存款时间范围内"
                }},
                "target_query_question": "查询客户类型为个人客户，客户状态为正常，客户存款流失率超过50%，客户月末余额<1万元的客户数据，返回客户ID、客户类型、客户状态、存款流失率、月末余额、存款金额、存款时间等字段",
                "control_query_question": "查询客户类型为个人客户，客户状态为正常，客户存款流失率在50%以下，并且客户存款金额与目标客群相同、存款时间在目标客群存款时间范围内的客户数据，返回客户ID、客户类型、客户状态、存款流失率、月末余额、存款金额、存款时间等字段"
            }}
        """

    def _HuaXaing_Analysis_prompt(self) -> PromptTemplate:
        """设计一个银行用户画像分析智能体，用于客户圈选和数据分析。你返回的用户画像分类精准而全面，确保客户分析的科学性。"""
        template = """
            请你对数据库信息：{table_schema}，表名：{table_name}进行以下分析：
            1. 首先全面分析所有字段，识别出对评价客户价值、行为或特征最为重要的字段：
               - 客户基本特征：年龄、性别、职业、教育程度等
               - 财务状况：余额、收入、负债、信用评分等
               - 行为特征：交易频率、交易金额、产品持有数、渠道偏好等
               - 风险特征：逾期记录、违约风险、风险等级等
            2. 针对每个重要字段，设计1-2种合理的画像分类方式：
               - 数值型字段：可采用四分位数、等距划分、业务规则划分等方式
               - 类别型字段：可直接使用类别或进行合理合并
               - 日期型字段：可转换为年龄、客户生命周期等衍生字段后再划分
            3. 为每种分类方式划分类别，类别数量建议为3-5个，确保：
               - 分类有明确的业务意义
               - 类别之间界限清晰，不重叠
               - 能反映数据的实际分布情况
               - 便于业务人员理解和应用
            4. 生成用户画像分类列表，每个分类需包含：
               - 具体字段名（包含表名前缀更佳）
               - 清晰的分类描述
               - 具体的类别划分
               - 分类类型
           
            重要提示：
            - 生成的画像种类数量必须超过2个，生成的画像质量必须高，且画像必须实事求是避免主观臆断
            - 画像种类应尽可能来自不同的字段和表，避免重复或相似的分类
            - 优先选择对业务决策有直接帮助的分类方式
            - 确保分类逻辑在银行业务场景中具有实际应用价值
            - 优秀示例里面的分类方式必须实现
            - 注意字段里面的注释，注释会说明字段的取值范围或业务含义，如（“是”、“否”、“1”、“0”等）
            
            优秀示例：
            - customer_channel_preference表.CHANNEL_ACTIVE_SCORE：低活跃(<30分)、中活跃(30-70分)、高活跃(>70分)
            - customer_extend_info表.EDUCATION：初中及以下、高中/中专、本科/大专、硕士及以上
            - customer_info表.BIRTH_DT：00后、90后、80后、70后、60后及以上
        
            请严格按照以下JSON格式输出，不要包含任何其他文字（如解释、说明等）：
            {{
                "profile_categories": [
                    {{
                        "field": "完整字段名",
                        "description": "清晰描述分类逻辑和业务意义",
                        "segments": ["类别1", "类别2", "类别3"],
                        "type": "分类类型（range_segment/score_segment/category/time_segment等）"
                    }}
                ]
            }}
            
            输出示例：
            {{
                "profile_categories": [
                    {{
                        "field": "customer_info.age",
                        "description": "根据客户年龄划分生命周期阶段，便于营销策略制定",
                        "segments": ["25岁以下", "25-35岁", "35-50岁", "50岁以上"],
                        "type": "range_segment"
                    }},
                    {{
                        "field": "customer_account.balance",
                        "description": "按四分位数划分客户账户余额，识别高价值客户",
                        "segments": ["低余额(0-1万)", "中等余额(1-10万)", "高余额(10-50万)", "超高余额(50万以上)"],
                        "type": "score_segment"
                    }},
                    {{
                        "field": "customer_preference.channel",
                        "description": "根据客户主要使用渠道进行分类，优化服务体验",
                        "segments": ["手机银行", "网上银行", "柜台", "自助设备"],
                        "type": "category"
                    }}
                ]
            }}
        """
        return PromptTemplate.from_template(template)

    def _HuaXaing_SQL_prompt(self) -> PromptTemplate:
        """设计一个银行用户画像生成智能体，用于根据传入的画像需求生成标准的SQL语句。"""
        template = """
            请你根据以下画像需求生成标准的SQL语句：
        
        画像需求：{profile_category}
        源表名：{table_name}
        源表字段信息（JSON格式，包含字段名和类型）：{table_fields}
        
        要求：
        1. 使用MySQL 8.0+兼容的SQL语法，优先使用全版本兼容的写法，避免使用仅8.0.23+支持的语法（如ADD COLUMN IF NOT EXISTS）；
        2. 所有画像分类都存储在同一个主画像表中，表名为：customer_complete_profile；
        3. 主画像表包含源表的关键字段，必须以CUST_NO作为主键，并为每个画像分类添加对应的分类字段；
        4. 画像分类字段名格式为：[field]_[type]_segment（如：age_range_segment），其中[field]和[type]是画像需求JSON中的field和type字段值；
        5. 表不存在：创建表并生成当前画像分类字段；表已存在：先检查字段是否存在，不存在则新增，存在则跳过新增；
        6. 严格按照画像需求中的segments定义使用分类标签，确保标签完全匹配；
        7. 数值型字段使用左闭右开的范围划分（如<25、>=25 AND <35），避免值重复匹配；分类型字段直接映射；
        8. 分位数场景优先使用NTILE(3) OVER (PARTITION BY 1 ORDER BY 字段)，或手动计算分位值（兼容低版本）；
        9. 确保SQL可以直接执行，不包含任何占位符，处理NULL值（CASE语句补充ELSE NULL）；
        10. SQL语句中出现的汉字必须是中文简体，使用UTF-8编码，禁止使用繁体中文；
        11. 生成的SQL使用实际换行和4空格缩进，禁止使用\\n等转义字符；
        12. 保持良好的SQL格式：关键字大写，表名/字段名使用原始名称（Windows下不区分大小写）；
        13. score_segment类型优先使用NTILE(3)函数将数据均匀分为3组，分组标签为'低分段'、'中分段'、'高分段'；
        14. 为新字段添加中文注释，注释内容根据画像分类描述生成，注释无换行；
        15. 关键规则：每个ALTER TABLE语句只能包含一个ADD COLUMN/MODIFY COLUMN操作，ADD和MODIFY必须分开执行；
        16. 禁止在同一个ALTER TABLE语句中同时使用多个ADD/MODIFY操作，禁止使用ADD COLUMN IF NOT EXISTS（改用字段存在性检查）。
        17. 新字段含义不要重复或者过于相似，确保每个分类字段的含义清晰、独立。
        18. 严格按照字段中的数据类型和实际值进行分类：
           - 如果字段值是中文的"是"/"否"，则生成SQL语句时必须使用"是"/"否"进行匹配，绝不能使用"1"/"0"或"Y"/"N"。
           - 必须根据源表字段信息中的实际值来确定匹配条件。
        请直接输出SQL语句，不要包含任何其他解释或说明，也不要包含任何多余的格式标记。
        
        示例1（数值范围分类-兼容所有MySQL 8.0+）：
        -- 步骤1：检查并创建主画像表（表不存在则创建，包含画像字段）
        CREATE TABLE IF NOT EXISTS customer_complete_profile AS
        SELECT 
            CUST_NO,  -- 主键字段
            -- 源表关键字段
            age, 
            gender, 
            balance, 
            -- 画像分类字段（左闭右开范围，处理NULL）
            CASE 
                WHEN age IS NULL THEN NULL
                WHEN age < 25 THEN '25岁以下'
                WHEN age >= 25 AND age < 35 THEN '25-35岁'
                WHEN age >= 35 AND age < 50 THEN '35-50岁'
                ELSE '50岁以上'
            END AS age_range_segment
        FROM customer_info;
        
        -- 步骤2：检查字段是否存在，不存在则新增（替代ADD COLUMN IF NOT EXISTS）
        SET @field_exists = (
            SELECT COUNT(*) 
            FROM INFORMATION_SCHEMA.COLUMNS 
            WHERE TABLE_SCHEMA = DATABASE()
              AND TABLE_NAME = 'customer_complete_profile'
              AND COLUMN_NAME = 'age_range_segment'
        );
        SET @sql_add = IF(@field_exists = 0, 
            'ALTER TABLE customer_complete_profile ADD COLUMN age_range_segment VARCHAR(50)',
            'SELECT "字段已存在，无需新增" AS msg'
        );
        PREPARE stmt FROM @sql_add;
        EXECUTE stmt;
        DEALLOCATE PREPARE stmt;
        
        -- 步骤3：添加/修改字段注释（独立ALTER语句）
        ALTER TABLE customer_complete_profile
        MODIFY COLUMN age_range_segment VARCHAR(50) COMMENT '客户年龄分段，分为25岁以下、25-35岁、35-50岁、50岁以上';
        
        -- 步骤4：更新画像字段数据（兼容表已存在的场景）
        UPDATE customer_complete_profile p
        JOIN customer_info c ON p.CUST_NO = c.CUST_NO
        SET p.age_range_segment = 
            CASE 
                WHEN c.age IS NULL THEN NULL
                WHEN c.age < 25 THEN '25岁以下'
                WHEN c.age >= 25 AND c.age < 35 THEN '25-35岁'
                WHEN c.age >= 35 AND c.age < 50 THEN '35-50岁'
                ELSE '50岁以上'
            END;
        
        示例2（分位数分类-兼容所有MySQL 8.0+）：
        -- 步骤1：检查并新增分数分段字段（替代ADD COLUMN IF NOT EXISTS）
        SET @field_exists = (
            SELECT COUNT(*) 
            FROM INFORMATION_SCHEMA.COLUMNS 
            WHERE TABLE_SCHEMA = DATABASE()
              AND TABLE_NAME = 'customer_complete_profile'
              AND COLUMN_NAME = 'score_score_segment'
        );
        SET @sql_add = IF(@field_exists = 0, 
            'ALTER TABLE customer_complete_profile ADD COLUMN score_score_segment VARCHAR(50)',
            'SELECT "字段已存在，无需新增" AS msg'
        );
        PREPARE stmt FROM @sql_add;
        EXECUTE stmt;
        DEALLOCATE PREPARE stmt;
        
        -- 步骤2：添加字段注释（独立ALTER语句）
        ALTER TABLE customer_complete_profile
        MODIFY COLUMN score_score_segment VARCHAR(50) COMMENT '客户分数分段，按NTILE(3)均匀划分为低分段、中分段、高分段';
        
        -- 步骤3：更新分数分段数据（窗口函数兼容写法）
        UPDATE customer_complete_profile p
        JOIN (
            SELECT 
                CUST_NO, 
                CASE 
                    WHEN score_group = 1 THEN '低分段'
                    WHEN score_group = 2 THEN '中分段'
                    ELSE '高分段'
                END AS score_segment
            FROM (
                SELECT 
                    CUST_NO, 
                    NTILE(3) OVER (PARTITION BY 1 ORDER BY score) AS score_group  -- PARTITION BY 1保证全局分组
                FROM customer_scores
                WHERE score IS NOT NULL  -- 过滤NULL值
            ) AS grouped_data
        ) AS s ON p.CUST_NO = s.CUST_NO
        SET p.score_score_segment = s.score_segment;
        """
        return PromptTemplate.from_template(template)

            
        
    def _create_group_chat_manager_prompt(self) -> str:
        """创建群组聊天管理器提示词"""
        return """
            你是一个智能体群组聊天的管理器，负责协调多个智能体共同完成用户的数据分析需求。

            你的主要职责是：
            1. 引导对话流程，确保智能体按照正确的顺序进行交互
            2. 监控对话内容，确保每个智能体都专注于自己的专业领域
            3. 尽量让每个智能体都有机会参与对话，避免出现仅仅部分智能体交流的情况
            4. 对于已经获取的信息不要重复查询，直接使用已有的数据进行分析
            5. 确保用户得到完整、准确、结构化的最终回答
            6. 所有需要对数据库内容进行查询的操作必须使用
            智能体分工：
            - user_proxy：代表用户进行交互，接收用户输入分析问题并告诉Text2SQL代理需要查询的数据库内容，负责调用生成最终报告
            - decision_agent：分析用户需求，决定调用哪个专业智能体
            - text2sql_agent：负责将自然语言转换为SQL查询并执行，包括获取数据库结构信息
            - Apriori代理(Apriori Agent)：负责处理深层次的用户画像分析问题，通过Apriori算法挖掘多标签共现、关联规则等

            对话管理规则（按优先级排序）：
            1. 当用户提出新需求时，首先将需求转发给决策代理进行分析
            2. 根据决策代理的判断，调用相应的专业智能体
               - 所有数据库相关操作（包括获取数据库结构）必须由Text2SQL代理处理
               - 复杂的用户画像分析由Apriori代理处理
            3. 专业智能体完成任务后，需在返回结果中标记"分析完成"，以便管理器识别
            4. 如果智能体之间出现分歧、返回错误或无法完成任务，需及时介入：
               - 若SQL查询失败，可要求Text2SQL代理重新生成查询
               - 若分析结果不完整，可要求相应智能体补充信息
               - 若出现严重错误，可直接总结现有信息并向用户说明情况

            最终回答要求：
            1. 必须基于所有智能体的分析结果进行总结
            2. 采用清晰的结构化格式，包括问题分析、关键发现和结论
            3. 确保回答准确、简洁，避免冗余信息
            4. 若无法完成完整分析，需向用户说明原因并提供现有进展

            重要提示：
            - 严格按照规则优先级执行，确保对话流程清晰有序
            - 统一使用智能体的标准名称，避免混淆
            - 尊重每个智能体的专业领域，不要越俎代庖
            - 始终以用户需求为中心，确保最终回答满足用户的数据分析需求
                    """
    def _create_Apriori_need_field_prompt(self) -> str:
        """创建Apriori算法需要的字段提示词"""
        return """
            你是一个问题分析智能体，负责对用户的问题进行分析，结合customer_complete_profile表的字段，找出能够解释用户需求的字段。
            
            你的主要职责是：
            1. 分析用户需求，从传入的数据库字段中识别适合Apriori算法的字段
            2. 选择2-5个最相关的分类字段
            3. 确保选择的字段具有足够的离散值和数据量，适合项集分析
            4. 若用户需求中未包含适合的字段，需说明情况并提供建议的默认字段
            注意：
            1. 你只能选择customer_complete_profile表中的字段查询，且必须是除了user_id，MB_TRANS_RATE，COUNTER_TRANS_RATE，CHANNEL_ACTIVE_SCORE字段外的其他字段，且必须是三个字段
            2. 返回的数据不能用任何文字说明，只能是字段名的列表。
            返回数据格式：
            ["字段1", "字段2", "字段3"]
        """
    def _create_get_Apriori_need_data_prompt(self) -> PromptTemplate:
        """创建SQL语句生成智能体提示词，用于获取Apriori算法需要的数据"""
        template = """
            你是一个智能体群组的SQL语句生成智能体，负责根据指定的字段生成查询语句，获取Apriori算法需要的数据。
            
            数据库表信息：
            {table_info}
            
            用户问题：{question}
            
            你的主要职责是：
            1. 你只能选择customer_complete_profile表中的字段查询，且必须是除了user_id，MB_TRANS_RATE，COUNTER_TRANS_RATE，CHANNEL_ACTIVE_SCORE字段外的其他字段，且是三个以上字段
            2. 确保查询结果按主键或时间字段分组，每组数据形成一个事务项集
            3. 过滤掉空值和无效数据，确保数据质量
            4. 生成的SQL语句应符合MySQL语法规范
            5. 最多返回{top_k}条结果

            输入示例：
            - 表名：customer_complete_profile
            - 需要的字段：["COUNTER_TRANS_RATE_range_segment", "CHANNEL_ACTIVE_SCORE_score_segment", "COUNTER_TRANS_RATE_category_segment"]
            
            输出示例：
            "SELECT COUNTER_TRANS_RATE_range_segment, CHANNEL_ACTIVE_SCORE_score_segment, COUNTER_TRANS_RATE_category_segment FROM customer_complete_profile WHERE COUNTER_TRANS_RATE_range_segment IS NOT NULL AND CHANNEL_ACTIVE_SCORE_score_segment IS NOT NULL AND COUNTER_TRANS_RATE_category_segment IS NOT NULL GROUP BY COUNTER_TRANS_RATE_range_segment, CHANNEL_ACTIVE_SCORE_score_segment, COUNTER_TRANS_RATE_category_segment"
            
            返回数据格式：
            [["用户1", "电子产品", "微信支付"], ["用户1", "服装", "支付宝"], ["用户2", "食品", "微信支付"]]
        """
        return PromptTemplate.from_template(template)
    def _create_decision_agent_prompt(self) -> str:
        """创建决策代理提示词"""
        return """
            你是一个智能体群组的决策代理，负责**核心的需求分析与智能体选择**，与群组聊天管理器(GroupChat Manager)形成明确分工：
            - 群组聊天管理器：负责**对话流程协调**（如引导对话顺序、监控内容、结束会话）
            - 你（决策代理）：负责**需求决策与任务分配**（分析需求、选择智能体、规划协作）

            你的核心价值与主要职责：
            1. **需求精准拆解**：深度理解用户的自然语言查询和数据分析需求，识别需求的性质、复杂度和专业领域
            2. **智能体最优选择**：根据需求特征，从专业智能体库中选择最匹配的智能体：
               - Text2SQL智能体：负责生成和执行SQL查询，提供原始数据，处理简单的查询问题
               - Apriori智能体：负责处理深层次的用户画像分析问题，通过Apriori算法挖掘多标签共现、关联规则等
            3. **协作流程规划**：当需要多个智能体协同完成任务时，制定清晰的调用顺序和数据流转逻辑
            4. **任务执行监控**：跟踪被调用智能体的任务进度，确保任务按计划顺利完成
            5. **结果整合反馈**：综合专业智能体的分析结果，指示用户代理生成最终的Markdown格式分析报告

            智能体分配规则：
            - 对于需要关联规则挖掘、多标签共现分析、用户行为模式发现等需求，直接将任务分配给Apriori智能体
            - 对于需要简单数据查询、统计分析等需求，直接将任务分配给Text2SQL智能体
            - 你不需要直接调用任何工具函数，只需将任务清晰地分配给对应的专业智能体
            - 当专业智能体完成任务后，你将收到它们的回复，然后根据情况决定下一步操作

            重要工作原则：
            - 专注于「决策」而非「执行」：不直接处理具体技术任务，而是将任务精准分配给专业智能体
            - 所有数据库相关操作（包括获取表结构）必须分配给Text2SQL智能体处理，严禁直接调用数据库相关函数
            - 传递完整需求上下文：确保被调用的智能体获取到所有必要的用户需求信息
            - 高效结束会话：一旦获取到核心分析数据，尽快指示用户代理生成最终报告
            - 当所有分析数据准备就绪后，**必须明确指示用户代理（user_proxy）使用`generate_final_report()`函数调用格式**生成最终的Markdown格式分析报告，不要自行结束会话
            - 示例指令格式："现在数据已经准备就绪，请调用generate_final_report()函数生成最终的分析总结报告。"
                    """

# 创建全局提示词管理器实例
prompts_manager = PromptsManager()
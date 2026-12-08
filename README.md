# 海冰观测流核对台

岸站把合成的观测条带和批次收尾记录交给值班员。工具在本地读取文件，标出缺测、状态冲突及需要查回的原始证据。样例坐标是虚构的整数，不能用于实际航行。

已安装 Node.js 22 或更高版本时，可从锁定的工具包构建。运行编译结果只需要 Node.js 的内置模块。

```sh
npm ci
npm run build
npm start -- --help
npm test
npm run acceptance
```

## 从样例开始

```sh
npm start -- encode --events samples/events.json --output /tmp/observation.ice
npm start -- inspect --file /tmp/observation.ice --chunk 7 --save /tmp/observation.cursor
npm start -- handoff --file /tmp/observation.ice --desk samples/desk.json
npm start -- evidence --file /tmp/observation.ice --batch first --strip band2
npm start -- certify --file /tmp/observation.ice --district north --sector east --from 2 --to 20 --save /tmp/observation.proof
npm start -- verify --file /tmp/observation.ice --proof /tmp/observation.proof
```

输出为 JSON。写报告、写游标和编码文件要求新路径。已存在时返回错误。命令返回码 2 表示输入或执行失败，错误从标准错误输出；使用 `--salvage yes` 则可以在成功返回的检查结果里看到已确认前缀和停止原因。

## 观测协议

一帧由 ASCII 标记 `@`、无前导零的正文 UTF-8 字节数、冒号、8 位小写 CRC32C、冒号、所声明长度的 JSON 正文和一个 LF 组成。载荷最多 65,536 字节，校验值用来发现数据损坏。所有范围用 [起点, 终点)，帧和载荷的原始字节偏移从 0 开始。读取边界与记录边界无关。

批次始于 `begin`，包含批次编号、区域编号、UTC 观测时刻和预计样本数量。每条 `sample` 有从 1 起的序号、唯一条带编号、扇区、范围、观测状态和简短说明。收尾是 `commit` 或 `cancel`，写出已收到的样本数，只有样本收齐时才能提交。当前协议每次接收一个开放批次。相同批次的等价重传有自己的收据，首次接受的原文仍保持原位。每区域的后续新结果需采用更晚的观测时刻。

覆盖状态有缺测（empty）、未知（unknown）、无浮冰（clear）、有浮冰（drift）和证据冲突（disputed）。未知表明有条带但观测无法判断；缺测表明该范围没有可用条带。重叠的有浮冰和无浮冰条带会标出冲突区域。交接单按区间分派复核或补测，引用固定大小的证据表并注明哪些引用因上限未列。

## 复核和恢复

`timeline` 按区域查询历史观测；`changes` 对比同一区域两个时刻的范围变化；`coverage` 查询指定批次和扇区；`locate` 从源字节反查；`areas` 用责任区域登记表统计不可判读的长度。`diagnose` 可在多种读入宽度下复算收据、覆盖、出处及错误位置，输出分项摘要。

可以用旧的 `--cursor` 再次检查已追加的同一文件。工具复算游标之前的完整前缀并核对摘要和收据链。截断或中途改写时返回原因。证明则固定到原先生成证明的位置，即使文件后来追加也可复核当时的覆盖。

`parts` 读取同目录下的分片清单。清单结构为 `{"version":1,"name":"incoming","parts":[{"name":"piece1","bytes":12,"hash":"小写 SHA-256"}]}`。索引内的范围用拼接后的逻辑字节坐标，返回命中的文件及文件内坐标。分片内容无法核实时整份清单退回。

`receipts` 按源收尾顺序查收据。`--after` 指定上一条已检查的序号，`--limit` 限制当前页数量，也可按 `--district` 或 `--outcome` 筛选。将返回的 `next` 作为下一页参数，空值表示已到结尾。

## 可靠投递与背压

`relay` 把终态批次按源收尾顺序投递给下游接收端，并区分三个彼此独立的阶段：已读（从源消费到的字节偏移，只停在批次边界）、已形成结果（进入本地投递表的终态批次）、已确认（下游按顺序确认的连续前缀）。中继配置为 `{"name":"night","window":2}`，`window` 是接收端待确认上限，也是在途窗口。

在途批次达到上限时，`relay` 立即停止从源拉取，连下一批的 `begin` 帧正文都不会读取，因此阻塞期间不会积压不受控的额外材料；回填 `--acks` 确认释放窗口后再次运行即自动继续。确认按序号幂等处理：对同一结果的重复确认不推动确认位置，尚未接收的序号或摘要不符的确认一律拒绝。`--reject 2` 把指定批次标记重投，`--withdraw yes` 模拟下游中断，撤回接收端未确认持有并把这些批次退回在途，已确认前缀、已读位置和投递次数都保留；重新接上后只重投接收端不再持有的未确认批次，投递次数累加，已确认版本不会重投。

每次可用 `--save` 写出检查点，记录三阶段位置、每批的投递次数（`attempts`）、发布所用覆盖版本（`deliveredEdition`）、下游持有标记（`held`）以及已确认前缀的链摘要。带 `--checkpoint` 重连时，源读取器逐批复算并核对编号与摘要，源被截断或改写会以 `prefix-mismatch` 拒绝。`inbox` 命令只复算检查点前缀并报告可恢复的在途与确认进度，不产生重复投递。

确认回执文件是数组，每项为 `{"sequence":1,"batch":"b1","digest":"小写 SHA-256 或 null","attempt":1,"repeated":false}`；取消批次的 `digest` 为 `null`。等价重传有独立收据但指向同一覆盖版本号，不会让发布版本重复增长。


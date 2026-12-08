# Rust标准库：MPMC/MPSC实现  
>**Reference**：
[Std::Sync::mpmc](https://doc.rust-lang.org/std/sync/mpmc/index.html),
[Std::Sync::mpsc](https://doc.rust-lang.org/std/sync/mpmc/index.html)

Channel是Rust的Sync模块的mpsc子模块（后文均大写处理）所提供的抽象概念  
其中MPSC的全称为“Multip-producer-Single-consumer”  
因此整个Channel被抽象为两个单位结构  
- Sender/SyncSender，即生产者。但在Channel概念中，它被描述为发送者  
- Receier，即消费者。但在Channel概念中，它被描述为接收者  
其中，MPSC以及它的内部实现中存在对应多个使用情景的Channel概念所对应的结构  
但RustStd为其提供了一个统一的接口函数  
即.channel()，最终会输出一个元组(Sender, Receier)，各自对应一个所有者  
  
对于MPSC而言的Sender的结构如下所示  
``` rust
struct Sender<T> {  
    inner:mpmc::Sender<T>,  
}  
```
如我们所见，MPSC的Sender在实际上映射了MPMC所定义的Sender结构  
（此处前提建立在Rust1.60版本以后，如果为早期版本则MPSC是机制完整的，独立实现的，并且没有MPMC）  
其中MPMC的全称为“Multip-producer-Multip-consumer”  
而MPSC是MPMC的特化情景——假设“有且仅有唯一的consumer”  
这里，RustStd为自己所定义的MPSC/MPMC分别做了对应的定义  
- “MP”（多生产者），这里需要区别MPSC和MPMC的情景  
- MPSC：每一个Sender均可以被Clone。Receiver除外，会破坏“SC”前提  
- MPMC：每一个Sender和Receiver均可以被Clone  
- “SC”（单消费者）：每一个（处于同函数域）线程可以向唯一的Receiver发送数据  
- “MC”（多消费者）：每一个（同上）线程可以向一或多个Receiver发送数据  
但是，如果我们尝试深入Std的Source部分  
我们会发现MPSC的绝大多数实现均映射着MPMC的内部结构/方法  
因此我们接下来的理论部分是从MPMC视角切入，而MPSC作为特例来描述  
  
根据前文我们所阐述的理论模型，MPMC的Channel结构中应当包含下述概念  
- Sender，生产者。由于我们已经假设多生产者前提，它是一个“队列”  
- Receiver，消费者。同上前提，它也是一个“队列”  
- “公共内存”，Sender和Receiver进行数据交换的内存区  
  根据不同的内存实现，可分为三个内存细节  
  - Buffer，线性上限的内存数组  
  - LinkTable，通过LinkNode的相互连接而实现软上限的非线性图内存  
  其中各Node通过自结构内的指针指向访问各边Node  
  - Packet，将公共内存与Sender/Receiver耦合，读写行为直接访问目标内存  
  由于Rust生命周期特性，Packet伴随Sender/Receiver函数域销毁而销毁  
  因此Packet在整个Rust函数中是“临时”的，它有一个别称“Zero”（零内存占用）  
由于内存实现的不同，这使得Sender/Receiver不能享有共同的逻辑方法  
因此Sender/Receiver，以及共同映射两者概念的Channel  
根据不同的内存实现，Channel（以及Sender/Receiver）也对应着不同的实现  
  
共通而言，如果我们任由Sender和Receiver不受控制地在“公共内存”中任意读写  
由于我们无法确保数据修改的逻辑时序，易知Receiver难以获得特定时间戳的目标数据  
因此我们首先需要通过一种封装结构，以控制Sender的写行为  
限制Sender在Receiver读完成之前，使其挂起  
此处实质的需要是一种仲裁机制  
- 引入将Sender/Receiver同时封装的结构，通过上层结构方法切换Send/Receive  
  区别下文，Sender和Receiver无法各自Notify对方  
  而是Sender/Receiver的共同上层结构中定义对应状态  
  以控制Sender或Receiver在状态X/Y中挂起对方  
  但是该方案仅限于并发流串行化的前提下有效  
  即对应于Sender/Receiver进行数据交换时  
  双方在各自状态中，各自有且仅有唯一并发流时，逻辑正常  
  如果为否，这又回到了上面所言的问题——“无法确保数据修改的逻辑时序”  
  因此如果Channel在并行前提下使用该方案，会陷入问题套环的死锁  
  而这是与MPMC情景的假设是相违背的——该方案是无解的  
- Sender/Receiver能够各自Notify对方  
  所以对于Sender而言，需要一套将自身行为封装为内部队列的内存结构  
  并封装一个自Notify的方法以唤起对应Operation，即写行为  
  在前述前提下，Sender极有可能会被不受控制的Receiver所唤起  
  因此Receiver也同样需要该结构的封装  
  自此，我们可以简单地为该结构命名为“Waker“  
  Waker将Senders和Receivers（复数）封装为两个队列  
  - Selectors，被选择者。此处的并发流的对方已经完成了数据处理  
    此时它们应当在Notify时被唤起并操作对应的数据  
  - Observers，观察者。此时对方并未完成数据处理  
    观察者在下一次Notify时应当保持挂起（会操作到非原子的数据），即待机  
  并且，Waker在各Channel中各自保持串行（单例），但是内部封装着应当并行的并发流  
  所以Rust的MPMC在使用Waker时存在隐性前提  
  即Waker各自对应，且在上层结构中有且仅有两个（分别对应生产者-消费者）  
  当串行化的Waker被Notify时，这时串行的Waker才会展开内部封装的并发流  
  于是对应回Sender/Receiver来说，它们则拥有并行的能力（外串行而内并行）  
  其中，此处的“并行能力”是一个伪命题，是MPMC库的“TurstMeBro”谎言  
  MPMC在使用任何Waker结构时，其上层结构均会施加Mutex锁，或完全不使用  
  也就是说，在MPMC内的实现中，Waker有且仅有并发流被串行化时，才被使用  
  但是Waker的“并行能力”确实存在——当且仅当用户使用库所定义的方法  
  一旦用户尝试超出它的方法而使用，你必须考虑Waker内的数据是无锁的  
  这无可厚非，Waker在MPMC库中定位并非需要承担并行导致的数据修改风险  
  在不考虑该风险的情况而言，这为它带来了可并行计算的能力，从而提高了计算效率  
  因此，如果我们只是在使用MPMC库内所公开的功能/API，它在内存上是SAFETY的  
  一旦尝试深入它的内部组件的细节，它们各自并不能确保组件（Waker）的独立安全性  
  此时，我们可以认为Waker仲裁机制  
  对于并行Sender/Receiver而言，在整个Channel概念中是相对SAFETY  
  这也是适用于MPMC情景的  
  但需要根据不同的内存实现而进行对应的修改  
  而这不是共通场景所讨论的话题了  
  
自此我们阐述了MPMC库内唯一的（勉强而言的）共通部分  
即Waker结构以及通过串行Waker而避免状态向多并发流暴露所带来的死锁循环问题  
但MPMC并非以精简的“公理式”的实现，相反它是相当特例的  
其根本原因则是内存使用场景及其定义的不同所导致的  
对于每一个特例情景，MPMC内部所定义的读写方法均各自不同  
具体细节，请参考STD中MPMC的源码实现，在此并不尝试深入  
  
让我们关注MPMC的第一个特例“Array”  
“Array”内存情景在MPMC实现中并非传统意义而言的数组  
但它的确符合一些数组的相关性质：连续内存且具有上限  
但我们此处无心深入它的细节，请参考下文对相关细节的描述  
所以此处我们的确假设它是一个“Array”  
在MPMC的“Array”特例的Channel，存在下述要素的组合  
- “Array”，Channel内向各自串行的Waker暴露的共享内存  
- Sender，向共享内存写入数据一端，封装Waker  
- Receiver，向共享内存读入数据一段并传向目标函数域，封装Waker  
其中，虽然Waker面向目标Waker和共享内存串行化  
但封装的Sender/Receiver在面向共享内存及其操作时却处于多并发流并行状态  
而这意味着任何一个Sender/Receiver可以容易地破坏任意位置的正确数据  
且“Array”不可能备份时间戳下的旧数据，导致数据错误且无法复原  
因此我们需要引入一个新的前提：“Array”双端的Sender/Receiver需要串行化  
  
在前文中，我们已经否定了状态共享的可能性  
所以在Waker内封装一个“Serialized“的内存会导致不可解的修改死锁  
于是我们需要为Waker基础上继续封装一个新的结构  
我们暂且将该结构命名为“SyncWaker”，并且该结构在后文中也同样需要使用  
  
SyncWaker是Waker的封装，它包括了如下的处理  
- 将Waker用Mutex封装，保证Waker任何内存位置所代表的并发流串行化访问  
  而Waker的内存位置分别对应各自的并发流  
  即（一或多个）并发流在尝试改变自己在Channel的状态（Selector/Observer）  
  会通过Mutex互斥锁进行串行化的处理  
- 默认Waker用Mutex封装的前提下，定义该前提下的该封装层的对应同名方法  
  但没有删除封装内部的Waker的对应方法——它是在该封装结构上定义的  
  由于SyncWaker和Waker具有不同的前提  
  因此双方各自的同名方法（Notify等）具有语义和预期行为上的部分偏差  
其中，除非我们正在面对一种极其特殊的需求（SyncWaker封装，用内部Waker方法）  
否则默认情况而言，SyncWaker的同名方法是“替代”Waker的同名方法的  
  
回到“Array”情景，我们尝试将SyncWaker引入  
并为该内存情境下的Sender/Receiver封装  
此时，SyncWaker保证了该情境下  
- 使用SyncWaker封装层的同名方法，保证Notify方法只能唤醒Waker内的单并发流  
  使得“Array”的共享内存在Sender/Receiver操作时处于串行化  
这解决了我们上述的核心问题  
- 通过SyncWaker内部的Mutex封装，保证Waker内部的并发流的自状态修改是串行化的  
  此时Channel在运行时各自存在两个并发流：一个Sender和一个Receiver  
  而这两个并发流需要各自一方的Notify以激活（否则挂起），因此它是串行的  
  
接着是“List”，是MPMC的第二个特例，以及默认API所假设的内存结构  
List即链表的使用——将数据存储到一个Node节点，节点内包括指向下一个Node的裸指针  
于是，该Channel中存在相关的要素  
- “List”，使用链表内存，将各数据节点写入堆内存，并提供对应内存地址的裸指针  
  其中，MPMC库尝试让数据节点的内存相对连续化，而在内部使用了连续数组  
  它没有使用SafeRust中的指针内存容器  
- Sender，向链表的共享内存写入目标数据  
  如果Sender单次写入的数据为多个时，会写入Node内的连续数组，以保证内存连续性  
  写入连续数组的数据如果超过了它的上限，挂载下一个节点的连续数组并等待它的挂载  
- Receiver，从链表的共享内存中读入目标数据，封装SyncWaker  
此时，我们会意识到Sender是完全没有Waker或SyncWaker封装的  
而Receiver是需要封装SyncWaker的，而两者并非对称的  
  
对于前者的Sender来说，它的每次写入行为是原子性的  
- 开始时，会创建一个新的Node节点，写入连续的Slot数组  
- 写入到Slot数组上限，再创建一个新Node节点  
- 重复上述循环  
- 完成自己的写入后，Notify对应的Receiver  
其中Sender的写入并不会尝试在已经被写入的Slot中进行二次写入，它是一次性的  
并且Sender不承担，也不具有对Slot内存的销毁能力，它是完全外包给Receiver的  
而且因为该Channel并未向上层结构提供Mutex锁  
因此我们可以认为它是并行的，在此基础上是内存SAFETY的  
  
但按照常理而言，Receiver只是读写目标数据的内存，它不应当具有破坏内存的能力  
从这一点而言，如果Receiver不承担内存销毁能力，这一条是成立的  
但MPMC就是将此处的内存修改能力赋予了Receiver  
- 尝试遍寻整个List内的Node，包括内部连续的Slot内存  
- 读取Slot内存，尝试在“内存无依赖”（细节参考下文）时销毁内存  
- 如果已经遍历到List的尾，不通知Sender而自行挂起，直到下一个Node节点存在  
其中Sender并不需要Receiver的Notify（也没有封装Waker/SyncWaker）  
因此在List情境中，Sender是持续工作的  
回到Receiver。之所以Receiver不得不封装SyncWaker的原因  
- Receiver不能在挂起时自己唤醒挂起的自己，需要外部Notify  
  这导致了它需要一个Waker结构来唤醒自我，唤醒者即Sender  
- Receiver承担着内存破坏（读后销毁内存）的风险  
  而使得将并发Receiver的并行化成为了不可控风险  
  于是需要将封装Waker并发队列的Receiver进一步地串行化  
  也就是前文我们所提及到的SyncWaker  
  
提起“零容量Channel”，我们首先的印象即“这是一个毫无共享内存的Channel“  
一般来说，人们会产生这样的观念  
- 数据传输不经过公共内存的共享，而是“一套未知的机制”等效的表达  
  这是一种浅层且不靠谱的直观看法  
- 数据传输不经过公共内存，而是在对象之间的内存  
  相对前者，这是有解释且确实可行的  
  但这不仅并非Rust的MPMC库所选择的方案  
  并且，它相当于为每一个Sender/Receiver增加内存的使用  
对于MPMC的第三种内存情景“Zero”，则是针对于Channel而言的”零内存“  
更进一步的解释，则是  
- 该内存伴随着函数域（栈）内存  
- 该内存生命周期小于Channel结构生命周期  
- 该内存仅存储单次信息  
其中，“Zero”的缘来则来自于第二条的描述——该共享内存是临时性的  
  
现在让我们整理Zero内存情景的Channel  
- Packet，使用栈内内存存储，生命周期小于（恒不等于）Channel本身  
  回顾前面两种内存情景，其内存被定义在Channel内部  
  因此，无论是Array或List，生命周期等于Channel本身  
- Sender，封装Waker  
- Receiver，封装Waker  
- Channel本身通过Mutex串行化  
此时，我们暂且忽视第四条的存在  
于是我们假设该Channel内的并发流运行状态是并行的  
这时，我们会面临着一些具象的“共享内存向多并发流暴露”的问题  
但遵循着Waker的控制机制，也就是双方各自需要对方的Notify才能操作  
- Receiver不分时间戳地访问不受控制地Packet  
  而Sender无法担保自己的信息传递到目标Receiver  
- Sender不能确定目标Receiver  
  或者我们假设某个Sender接受所有的Receiver的写请求  
  然后我们怎么确认有多少个并发的Sender响应了目标呢  
  这对于目标Receiver是同理的  

但是，Zero也同样不使用SyncWaker，串行化的Waker  
于是，我们分为两个使用情景  
- Channel串行化，SyncWaker串行化导致的二次串行  
  这非常安全，但毫无意义——你正在保证串行流串行化  
  于是带来了毫无意义的性能开销  
- Channel不串行化，SyncWaker串行化导致的无效挂起  
  于是我们可以假设Sender/Receiver在Channel的并行化  
  并且因为Notify隐式串行化，这看起来是安全的  
  但这需要一个前提，Sender和Receiver同时确认一处内存  
  但是Zero内存情景的Packet内存生命周期小于Channel  
  而上文中，存在隐性前提：Sender/Receiver生命周期等于Channel  
  于是存在一个悖论：你需要SyncWaker同时确认一处内存，该内存不存在  
  因为该内存小于Channel生命周期，你不能100%确保内存存在  
所以，我们现在可以正视第四条的存在了  
  
所以，Zero情景而言的Channel是一个伪多并发流的实现  
有且仅有唯一串行流，以模拟多并发流的并行运行情景  
而这对应了我们最上文的理论所言的“单线程的并发”使用  
现在，让我们推演这个串行流的并行行为  
- Sender并发流运行，在栈中的Packet内存中写入目标数据  
  由于Channel被Mutex锁，此时有且仅有这一个串行流正在运行  
  于是我们假设这个栈内存属于Sender并发流，即这一个串行流  
- Sender并发流Notify对应的Receiver并发流，此时它被挂起  
  由于整个Channel是串行的，没有另一个并发流能够代表Receiver  
  因此，这个Receiver必须是当前的Sender代表的串行流  
  此时的情况则是  
  - Sender已经Notify完成Receiver，此时挂起  
  - Receiver没有并发流代表，它需要劫持整个Channel的串行流  
    由于Sender挂起，仲裁机制允许Sender串行流被Receiver劫持  
  - Receiver读取栈内Packet内存的数据  
    由于Receiver本质即被劫持的Sender串行流  
    原本在Sender写完成的Packet的栈内存即当前串行流的栈内存  
    此时Packet在没有访问控制（细节参考下文）情况下  
    会被Receiver访问到栈内存的Packet内存地址，完成读行为  
  - 销毁Packet内存，使后续所有的Sender写行为均创建一次新内存  
    我们可以认为这有两点  
    - 避免Sender的混淆，以及核心的“共享内存向多并发流暴露”问题  
    - 回应Zero的需求，它不应当存在一个稳定的长期内存  
  - Receiver去Notify对应的Sender，此时挂起  
    此时Sender参考第二条的描述，成功劫持该串行流  
  - 重复上述循环  
于是，这就是我们所看到的Zero情景下的Channel细节	    
  
现在让我们回到对Sender的讨论。MPMC的Sender结构如下所示  
``` rust
struct Sender<T> {  
    flavor: SenderFlavor<T>,  
}  
```
其中SenderFlavor是一个Enum类型  
``` rust
enum SenderFlavor<T> {  
    Array(counter::Sender<array::Channel<T>>),  
    List(counter::Sender<list::Channel<T>>),  
    Zero(counter::Sender<zero::Channel<T>>),  
}  
```
而counter是整个mpmc流程的核心结构，如下所示  
``` rust
struct Counter<C> {  
    senders: Atomic<usize>,  
    receivers: Atomic<usize>,  
    destory: Atomic<bool>,  
    Chan: C,  
}  
```
这也是.channel()函数所直接生成的对应于Channel概念的结构物  
并且其默认使用List情景的Sender实现方法，注册Sender和Receiver各为1个  
在此之后，如果需要更多的Sender/Receiver，可以直接使用.clone()进行创建  
此时.clone()会调用Counter的.acquire()方法，并在此数量上限上增加  
自此回来，RustStd认为Sender存在三种分歧情景的使用  
- Array，基于有边界数据缓冲区的使用情景  
  其中Buffer的实现并非传统意义而言的数组  
  它在内部实现中使用了堆内存，但尽可能使内存连续  
  通过显式声明其上限和延迟内存重申请内存的思想  
  计算堆内存连续内存的地址偏移量以获取连续内存中下一个数据的头字节  
  此时，这样的实现存在一些值得一提的特点  
  - 连续内存可以动态声明大小，并且支持实际内存的扩展  
    这一条会导致当前内存被销毁，而重新申请一块新的连续内存，请谨慎操作  
  - 内部Slot不自包含指针，对于硬件而言它并不需要持续计算下一个内存地址  
    进而减少了CPU而言的计算量，并因此提高了性能  
  - 在连续内存没有重申请之前，这块内存是固定大小且连续的  
    此时CPU可以直接将这块静态内存完整移动到缓冲Buffer区中  
    承接上一条：这不需要CPU通过指针计算下一个数据的内存地址  
    以及重新为应当为连续内存但使用传统链表组织内存的零碎内存进行整合  
  回到正文，内部Channel会尝试将Sender传递的信息传入Buffer（缓冲区）队列  
  此时Channel面临着两个问题  
  - 在Sender完成Send行为情况下如何同步Receiver进行Receiver  
  - MPMC假设下的Sender/Receiver均不小于1  
    而Channel却是一个公共的有限制内存的Buffer队列  
  其中，我们没有提及到的一个潜在问题是“栈溢出”  
  但该问题已经在内部的读写方法中存在对应Error分歧处理  
  回到上面的两个问题，对于前者而言，Rust定义了Waker结构  
  Waker尝试为Sender/Receiver进行静态队列的注册  
  并区分被选中者（Selector）和观察者（Observer）  
  以分别对应操作者（数据完成传输）和等待者（数据未完成传输）  
  其内部方法允许对应的Sender/Receiver互相Notify和空闲时阻塞  
  而后者则对应了上文我们所谓的“公共内存向多并发流暴露”的问题  
  而RustStd给出的方法则是引入SyncWaker，为Waker提供互斥锁以串行化		    
  后文不再赘述SyncWaker机制，仅提及概念使用  
- List，基于无边界的链表的使用情景  
  内部Channel会尝试将Sender传递的信息分配到链表内的各索引Block结构进行存储  
  连续的信息会分配至List文件内所定义的Slot结构，使用数组及数据的最小存储单元  
  其中Slot的上限是在全局变量写死的：$BLOCK_CAP= LAP- 1 {LAP= 32}$  
  Sender的内部写方法会因为链表的动态上限的本质  
  从而在每次写入时尝试创建新的Slot，这使得Sender在List实际上允许多并发写入  
  除此之外，如果我们尝试关注对立的读方法  
  我们会发现Receiver只是尝试等待“节点被写入”，而不是等待“Sender唤醒”  
  因此，Sender在List情境中既不使用SyncWaker，也不使用Waker的封装  
- Zero，基于“无内存使用”的一次性Channel使用  
  在内部机制上，它定义了一个函数域（栈）内临时的Packet内存  
  Packet由其内部的UnsafeCell专门存储“信息”（msg）数据  
  并且在Waker中定义一个指向Packet的裸指针，但无类型  
  该无类型的裸指针会在Read/Write会转换为具体的泛型裸指针  
  然后经过解引用获取目标内存地址的数据和类型信息  
  最终转换为Safe域内安全的引用  
  在Zero情景的Sender需要寻找一个配对的Receiver  
  而配对的本质即寻找Sender和Receiver所共通指向的Packet，以在msg中写入数据  
  并且因为需要Sender和Receiver相互配对而各自Notify，所以双方需要Waker封装  
  区别于使用SyncWaker的情景，Zero中的互斥锁是施加在ChannelInner上的  
  而非Waker之上，所以没有使用SyncWaker  
  Zero情景实际需要保证Senders和Receivers的整个数据交换流是串行的  
  而非Sender或Receiver各自在Channel进行读写行为的串行化  
  对于前者的说法，核心原因则是共享内存与单独的并发流进行了耦合  
  导致我们不能简单地认为行为的完成即代表并发流的销毁，因为这会导致内存一并销毁  
  此时的Mutex互斥是作用于“保证Channel事务是串行完整的”  
  对于后者的说法，则是每一个并发的流均在内部定义了独有的内存并相耦合  
  此时，仅需要确保Sender和Receiver的两个各自单独的并发流进行匹配  
  它们各自的读写行为分别作用于所耦合的内存，在流程中“没有公共内存”存在  
  而这是并发安全的，所以Waker对Sender/Receiver并发流提供了队列封装  
  一旦Send/Receive行为结束，Channel会自行销毁  
  因为信息已经完成传递，目标并发流可以在自己内存中的Packet中找到写入的“msg”  
  Packet会在Read行为结束后通过Drop而销毁内存  
  
在上文对Sender的陈述中，我们无形中经历了mpmc最为核心的Channel机制  
因此，在后文的Receiver阐述中，我们假设读者对mpmc的核心机制有大致的认知  
MPSC的Receiver毫无疑问是MPMC的封装  
``` rust
struct Receiver<T> {  
    inner: mpmc::Receiver<T>,  
}  
```
而MPMC的Receiver又封装了它的Flavor  
``` rust
struct Receiver<T> {  
    flavor: ReceiverFlavor<T>,  
}  
```
而Receiver的Flavor又对应了上述的三大情景  
``` rust
enum ReceiverFlavor<T> {  
    Array(counter::Receiver<array::Channel<T>>),  
    List(counter::Receiver<list::Channel<T>>),  
    Zero(counter::Receiver<zero::Channel<T>>),  
}  
```
Counter这个核心结构鉴于我们在上文呈现过  
这里直接切入Receiver对应三大场景的使用  
- Array，有边界缓冲区的使用情景  
  在Sender完成Write行为后Notify（Waker方法）对应的Receiver  
  Receiver尝试在Receive方法内定义一个读索引，并在Buffer中移动它，直到结尾  
  通过SyncWaker相互唤醒且保证并发Receiver是串行的  
- List，无边界链表的使用情景  
  Sender同样会在完成Write行为后对Receiver进行Notify  
  此时Receiver会尝试等待目标节点的数据写入，写入完成后进行读行为  
  读行为完成后，当以下情况发生时，尝试销毁目标块  
- 读取到Block的最后的节点  
- 另外的并发流因为该并发流正在发生的读行为而被阻塞销毁  
  此时并不需要该并发流确实地读取到最后节点的信息，就会发生销毁  
  在该情景中，Receiver被SyncWaker封装  
  这确保了Receiver是可被外部并发流唤醒的，且串行化  
- Zero，基于“无内存使用”的一次性Channel使用  
  Receiver会尝试寻找配对的Sender  
  配对完成后，Receiver会等待Sender将数据传递完成  
  当数据可用时，接收数据，并设置Ready信号（Packet）为True以销毁Packet  
  
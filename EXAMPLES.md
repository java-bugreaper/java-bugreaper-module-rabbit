# Examples of usage


#### Simple use in tests

```java
import io.bugreaper.modules.rabbit.Rabbit;

public class MyRabbit {
    Rabbit rabbit = new Rabbit(host, port, username, password);
    
    //..use base methods from Rabbit as is (rabbit.XXX)
}  
```

#### Test examples with asserts:

```java
private static final String defaultQueue = "default_2_queue";

@Test
void test() {

    rabbit.pushToQueue(defaultQueue, "test");
    rabbit.cleanQueue(defaultQueue);
    rabbit.pushToQueue(defaultQueue, "test_text1");
    rabbit.pushToQueue(defaultQueue, "test_text2");
    rabbit.seeCountMessagesInQueueExactly(defaultQueue, 2);                  

}
```

#### Test examples with grab list of objects from bucket
- Assert all list of messages (until at least one matches then check next in chain)
- [AssertableStringList](https://bug-reaper.gitlab.io/java-bugreaper-core/apidocs/io/bugreaper/core/assertable/stringlist/ListOperators.html) checks:
- customMatcher for [Strings type](https://hamcrest.org/JavaHamcrest/javadoc/3.0/org/hamcrest/Matchers.html)

```java
import static io.bugreaper.core.assertable.stringlist.ListOperators.*;

String defaultQueue = "default_queue";


@Test
void test() {
    
    // list can be asserted by chain
    rabbit.grabMessagesFromQueue(defaultQueue)
            .testInLIst(elementsCountInList(3))
            .testInLIst(stringContainsInList("test_text2"))
            .testInLIst(stringContainsInList("text1"))
            .testInLIst(jsonEqualsInList(Path.of("testdata/test1.json")))
            .testInLIst(jsonContainsInList(Path.of("testdata/test2.json")));
}
```

## Real examples here:
- ### [Report-rabbit](https://bug-reaper.gitlab.io/java-bugreaper-sandbox/#behaviors)
- ### [Tests](https://gitlab.com/bug-reaper/java-bugreaper-sandbox/-/tree/main/java-test-brokers)
/*
 * Copyright 2014-2025 Real Logic Limited.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <thread>
#include <gtest/gtest.h>

#include "gmock/gmock-matchers.h"

extern "C"
{
#include "aeron_agent.h"
#include "util/aeron_error.h"
}

class AgentTest : public testing::Test
{
};

TEST_F(AgentTest, shouldFailStartIfRunnerIsNull)
{
    EXPECT_EQ(-1, aeron_agent_start(nullptr));
    EXPECT_EQ(EINVAL, aeron_errcode());
    EXPECT_THAT(aeron_errmsg(), testing::HasSubstr("runner is null"));
}

class StateTest : public testing::TestWithParam<uint8_t>
{
};

INSTANTIATE_TEST_SUITE_P(
    NonInitState,
    StateTest,
    testing::Values(
        AERON_AGENT_STATE_UNUSED,
        AERON_AGENT_STATE_STARTED,
        AERON_AGENT_STATE_MANUAL,
        AERON_AGENT_STATE_STOPPED));

TEST_P(StateTest, shouldFailStartIfRunnerIsNotInTheCorrectState)
{
    aeron_agent_runner_t runner;
    runner.state = GetParam();

    EXPECT_EQ(-1, aeron_agent_start(&runner));
    EXPECT_EQ(EINVAL, aeron_errcode());
    EXPECT_THAT(aeron_errmsg(), testing::HasSubstr("runner must be in AERON_AGENT_STATE_INITED(1)"));
}

TEST_F(AgentTest, shouldRejectInitIfRunnerIsNull)
{
    aeron_agent_on_start_func_t on_start = [](void *state, const char *role_name){};
    aeron_agent_do_work_func_t do_work = [](void *){ return 0; };
    aeron_agent_on_close_func_t on_close = [](void *){};

    EXPECT_EQ(-1, aeron_agent_init(
        nullptr,
        "test",
        this,
        on_start,
        this,
        do_work,
        on_close,
        aeron_idle_strategy_noop_idle,
        this));
    EXPECT_EQ(EINVAL, aeron_errcode());
    EXPECT_THAT(aeron_errmsg(), testing::HasSubstr("Parameters must not be null"));
}

TEST_F(AgentTest, shouldRejectInitIfRoleNameIsNull)
{
    aeron_agent_on_start_func_t on_start = [](void *state, const char *role_name){};
    aeron_agent_do_work_func_t do_work = [](void *){ return 0; };
    aeron_agent_on_close_func_t on_close = [](void *){};

    aeron_agent_runner_t runner;

    EXPECT_EQ(-1, aeron_agent_init(
        &runner,
        nullptr,
        this,
        on_start,
        this,
        do_work,
        on_close,
        aeron_idle_strategy_noop_idle,
        this));
    EXPECT_EQ(EINVAL, aeron_errcode());
    EXPECT_THAT(aeron_errmsg(), testing::HasSubstr("Parameters must not be null"));
}

TEST_F(AgentTest, shouldRejectInitIfDoWorkIsNull)
{
    aeron_agent_on_start_func_t on_start = [](void *state, const char *role_name){};
    aeron_agent_on_close_func_t on_close = [](void *){};

    aeron_agent_runner_t runner;

    EXPECT_EQ(-1, aeron_agent_init(
        &runner,
        "test2",
        this,
        on_start,
        this,
        nullptr,
        on_close,
        aeron_idle_strategy_noop_idle,
        this));
    EXPECT_EQ(EINVAL, aeron_errcode());
    EXPECT_THAT(aeron_errmsg(), testing::HasSubstr("Parameters must not be null"));
}

TEST_F(AgentTest, shouldRejectInitIfIdleStrategyIsNull)
{
    aeron_agent_on_start_func_t on_start = [](void *state, const char *role_name){};
    aeron_agent_do_work_func_t do_work = [](void *){ return 0; };
    aeron_agent_on_close_func_t on_close = [](void *){};

    aeron_agent_runner_t runner;

    EXPECT_EQ(-1, aeron_agent_init(
        &runner,
        "test2",
        this,
        on_start,
        this,
        do_work,
        on_close,
        nullptr,
        this));
    EXPECT_EQ(EINVAL, aeron_errcode());
    EXPECT_THAT(aeron_errmsg(), testing::HasSubstr("Parameters must not be null"));
}

TEST_F(AgentTest, shouldInitAgent)
{
    std::atomic<bool> on_start_called(false);
    aeron_agent_on_start_func_t on_start = [](void *state, const char *role_name){};
    aeron_agent_do_work_func_t do_work = [](void *){ return 0; };

    int idle_counter;

    aeron_agent_runner_t runner;

    EXPECT_EQ(0, aeron_agent_init(
        &runner,
        "test ok",
        this,
        on_start,
        &on_start_called,
        do_work,
        nullptr,
        aeron_idle_strategy_yielding_idle,
        &idle_counter));
    EXPECT_EQ(AERON_AGENT_STATE_INITED, runner.state);
    EXPECT_TRUE(runner.running);
    EXPECT_EQ(on_start, runner.on_start);
    EXPECT_EQ(&on_start_called, runner.on_start_state);
    EXPECT_EQ(do_work, runner.do_work);
    EXPECT_EQ(nullptr, runner.on_close);
    EXPECT_EQ(aeron_idle_strategy_yielding_idle, runner.idle_strategy);
    EXPECT_EQ(&idle_counter, runner.idle_strategy_state);
    EXPECT_EQ(this, runner.agent_state);
    EXPECT_STREQ("test ok", runner.role_name);

    EXPECT_EQ(0, aeron_agent_close(&runner));
}

TEST_F(AgentTest, shouldStartExecutingOnANewThread)
{
    std::atomic<size_t> on_start_count(0);
    aeron_agent_on_start_func_t on_start = [](void *state, const char *role_name)
    {
        auto cnt = reinterpret_cast<std::atomic<size_t> *>(state);
        cnt->fetch_add(1);
    };

    typedef struct state
    {
        std::atomic<size_t> do_work_count;
        std::atomic<size_t> on_close_count;
    } agent_state_t;

    agent_state_t agent_state;
    agent_state.do_work_count = 0;
    agent_state.on_close_count = 0;

    aeron_agent_do_work_func_t do_work = [](void *state)
    {
        auto as = reinterpret_cast<agent_state_t *>(state);
        as->do_work_count.fetch_add(1);
        return 1;
    };

    aeron_agent_on_close_func_t on_close = [](void *state)
    {
        auto as = reinterpret_cast<agent_state_t *>(state);
        as->on_close_count.fetch_add(1);
    };

    std::atomic<size_t> idle_counter(0);
    aeron_idle_strategy_func_t idle_strategy_func = [](void *state, int work_count)
    {
        auto cnt = reinterpret_cast<std::atomic<size_t> *>(state);
        cnt->fetch_add(work_count);
    };

    aeron_agent_runner_t runner;

    EXPECT_EQ(0, aeron_agent_init(
        &runner,
        "brrr",
        &agent_state,
        on_start,
        &on_start_count,
        do_work,
        on_close,
        idle_strategy_func,
        &idle_counter));

    EXPECT_EQ(0, aeron_agent_start(&runner));
    EXPECT_EQ(AERON_AGENT_STATE_STARTED, runner.state);
    EXPECT_TRUE(runner.running);

    while (0 == on_start_count.load() || agent_state.do_work_count.load() < 5)
    {
        std::this_thread::yield();
    }
    EXPECT_TRUE(runner.running);
    EXPECT_EQ(0, agent_state.on_close_count.load());

    EXPECT_EQ(0, aeron_agent_stop(&runner));
    EXPECT_EQ(AERON_AGENT_STATE_STOPPED, runner.state);
    EXPECT_FALSE(runner.running);
    EXPECT_EQ(0, agent_state.on_close_count.load());
    EXPECT_EQ(agent_state.do_work_count.load(), idle_counter.load());

    EXPECT_EQ(0, aeron_agent_close(&runner));
    EXPECT_EQ(1, agent_state.on_close_count.load());
}

TEST_F(AgentTest, stopShouldRejectNullRunner)
{
    EXPECT_EQ(-1, aeron_agent_stop(nullptr));
    EXPECT_EQ(EINVAL, aeron_errcode());
}

class StateTest2 : public testing::TestWithParam<uint8_t>
{
};

INSTANTIATE_TEST_SUITE_P(
    InvalidStopTests,
    StateTest2,
    testing::Values(
        AERON_AGENT_STATE_UNUSED,
        AERON_AGENT_STATE_INITED,
        AERON_AGENT_STATE_STOPPING,
        AERON_AGENT_STATE_STOPPED));

TEST_P(StateTest2, shouldMarkAsNotRunningWhenStoppingInUnexpectedStates)
{
    aeron_agent_runner_t runner;
    runner.running = true;
    runner.state = GetParam();

    aeron_err_clear();

    EXPECT_EQ(0, aeron_agent_stop(&runner));
    EXPECT_EQ(0, aeron_errcode());
    EXPECT_FALSE(runner.running);
    EXPECT_EQ(GetParam(), runner.state);
}

TEST_F(AgentTest, shouldStopAgentInManualState)
{
    aeron_agent_runner_t runner;
    runner.running = true;
    runner.state = AERON_AGENT_STATE_MANUAL;

    EXPECT_EQ(0, aeron_agent_stop(&runner));
    EXPECT_FALSE(runner.running);
    EXPECT_EQ(AERON_AGENT_STATE_STOPPED, runner.state);
}

TEST_F(AgentTest, shouldReturnIsRunning)
{
    aeron_agent_runner_t runner;
    runner.running = true;

    EXPECT_TRUE(aeron_agent_is_running(&runner));

    runner.running = false;
    EXPECT_FALSE(aeron_agent_is_running(&runner));
}

TEST_F(AgentTest, shouldRunIdleStrategyWhenCalledDirectly)
{
    typedef struct
    {
        size_t call_count;
        int total;
    } idle_data_t;

    idle_data_t idle_data;
    idle_data.total = 0;
    idle_data.call_count = 0;
    aeron_agent_runner_t runner;
    runner.idle_strategy_state = &idle_data;
    runner.idle_strategy = [](void *state, int work_count)
    {
        auto data = reinterpret_cast<idle_data_t *>(state);
        data->call_count++;
        data->total += work_count;
    };

    aeron_agent_idle(&runner, 5);
    aeron_agent_idle(&runner, 0);
    aeron_agent_idle(&runner, -3);

    EXPECT_EQ(3, idle_data.call_count);
    EXPECT_EQ(2, idle_data.total);
}

TEST_F(AgentTest, shouldCallDoWorkDirectly)
{
    int count = 0;
    aeron_agent_runner_t runner;
    runner.do_work = [](void *state)
    {
        auto cnt = reinterpret_cast<int *>(state);
        return (*cnt)++;
    };
    runner.agent_state = &count;

    EXPECT_EQ(0, aeron_agent_do_work(&runner));
    EXPECT_EQ(1, aeron_agent_do_work(&runner));

    EXPECT_EQ(2, count);
}

TEST_F(AgentTest, shouldExitSilentlyIfDoWorkReturnsNegativeValue)
{
    std::atomic<size_t> call_count(0);
    aeron_agent_do_work_func_t do_work = [](void *state)
    {
        auto cnt = reinterpret_cast<std::atomic<size_t> *>(state);
        if (cnt->fetch_add(1) > 0)
        {
            AERON_SET_ERR(EINPROGRESS, "%s", "error");
            return -1;
        }
        return 1;
    };

    std::atomic<size_t> idle_counter(0);
    aeron_idle_strategy_func_t idle_strategy_func = [](void *state, int work_count)
    {
        auto cnt = reinterpret_cast<std::atomic<size_t> *>(state);
        cnt->fetch_add(work_count);
    };

    aeron_agent_runner_t runner;

    EXPECT_EQ(0, aeron_agent_init(
        &runner,
        "second",
        &call_count,
        nullptr,
        nullptr,
        do_work,
        nullptr,
        idle_strategy_func,
        &idle_counter));

    aeron_err_clear();

    EXPECT_EQ(0, aeron_agent_start(&runner));
    EXPECT_EQ(AERON_AGENT_STATE_STARTED, runner.state);
    EXPECT_TRUE(runner.running);

    while (0 == idle_counter.load())
    {
        std::this_thread::yield();
    }
    EXPECT_TRUE(runner.running);

    EXPECT_EQ(0, aeron_agent_stop(&runner));
    EXPECT_EQ(AERON_AGENT_STATE_STOPPED, runner.state);
    EXPECT_FALSE(runner.running);
    EXPECT_EQ(2, call_count.load());
    EXPECT_EQ(1, idle_counter.load());
    EXPECT_EQ(0, aeron_errcode());

    EXPECT_EQ(0, aeron_agent_close(&runner));
}

struct self_stop_result_t
{
    std::atomic<bool> attempted{ false };
    int result = 0;
    int errcode = 0;
    std::string errmsg;
    bool runningAfterStop = false;

    void attemptStop(aeron_agent_runner_t *runner)
    {
        result = aeron_agent_stop(runner);
        errcode = aeron_errcode();
        errmsg = aeron_errmsg();
        runningAfterStop = aeron_agent_is_running(runner);
        attempted.store(true);
    }

    // A stop that never returns means the agent thread is blocked joining itself. Abort rather than return,
    // so the blocked thread cannot later touch test state that has gone out of scope.
    void awaitAttemptOrAbort(const char *what) const
    {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (!attempted.load())
        {
            if (std::chrono::steady_clock::now() > deadline)
            {
                std::fprintf(stderr, "%s did not return within 5s\n", what);
                std::abort();
            }
            std::this_thread::yield();
        }
    }
};

class AgentStopFromOwnThreadTest : public testing::Test
{
protected:
    void SetUp() override
    {
        ASSERT_EQ(0, aeron_agent_init(
            &m_runner,
            "self-stopper",
            this,
            nullptr,
            nullptr,
            AgentStopFromOwnThreadTest::doWork,
            nullptr,
            aeron_idle_strategy_noop_idle,
            nullptr));
        ASSERT_EQ(0, aeron_agent_start(&m_runner));
        m_selfStop.awaitAttemptOrAbort("stop from the agent thread");
    }

    void TearDown() override
    {
        // A failed stop leaves the agent running with a pointer to this fixture, so it must not be destroyed.
        if (aeron_agent_stop(&m_runner) < 0)
        {
            std::fprintf(stderr, "stop from the test thread failed: %s\n", aeron_errmsg());
            std::abort();
        }
        aeron_agent_close(&m_runner);
    }

    static int doWork(void *state)
    {
        auto self = static_cast<AgentStopFromOwnThreadTest *>(state);
        if (!self->m_selfStop.attempted.load())
        {
            self->m_selfStop.attemptStop(&self->m_runner);
        }
        self->m_doWorkCount.fetch_add(1);
        return 1;
    }

    aeron_agent_runner_t m_runner = {};
    self_stop_result_t m_selfStop;
    std::atomic<size_t> m_doWorkCount{ 0 };
};

TEST_F(AgentStopFromOwnThreadTest, shouldReturnErrorInsteadOfJoiningItsOwnThread)
{
    EXPECT_EQ(-1, m_selfStop.result);
    EXPECT_EQ(EDEADLK, m_selfStop.errcode);
    EXPECT_THAT(m_selfStop.errmsg, testing::HasSubstr("agent self-stopper cannot be stopped from its own thread"));
}

TEST_F(AgentStopFromOwnThreadTest, shouldLeaveAgentRunningAfterRejectedStop)
{
    EXPECT_TRUE(m_selfStop.runningAfterStop);
    EXPECT_TRUE(aeron_agent_is_running(&m_runner));
    EXPECT_EQ(AERON_AGENT_STATE_STARTED, m_runner.state);
}

TEST_F(AgentStopFromOwnThreadTest, shouldKeepDoingWorkAfterRejectedStop)
{
    const size_t countAfterRejectedStop = m_doWorkCount.load();
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (m_doWorkCount.load() < countAfterRejectedStop + 10)
    {
        ASSERT_LT(std::chrono::steady_clock::now(), deadline) << "agent stopped doing work";
        std::this_thread::yield();
    }
}

TEST_F(AgentStopFromOwnThreadTest, shouldStopFromAnotherThreadAfterRejectedStop)
{
    aeron_err_clear();

    EXPECT_EQ(0, aeron_agent_stop(&m_runner)) << aeron_errmsg();
    EXPECT_EQ(AERON_AGENT_STATE_STOPPED, m_runner.state);
    EXPECT_FALSE(aeron_agent_is_running(&m_runner));
    EXPECT_EQ(0, aeron_errcode());
}

TEST_F(AgentTest, shouldRejectStopFromOnStart)
{
    struct on_start_state_t
    {
        aeron_agent_runner_t *runner;
        self_stop_result_t selfStop;
    };

    aeron_agent_runner_t runner = {};
    on_start_state_t onStartState;
    onStartState.runner = &runner;

    aeron_agent_on_start_func_t on_start = [](void *state, const char *)
    {
        auto s = static_cast<on_start_state_t *>(state);
        s->selfStop.attemptStop(s->runner);
    };
    aeron_agent_do_work_func_t do_work = [](void *){ return 0; };

    ASSERT_EQ(0, aeron_agent_init(
        &runner, "early-stopper", nullptr, on_start, &onStartState, do_work, nullptr, aeron_idle_strategy_noop_idle, nullptr));
    ASSERT_EQ(0, aeron_agent_start(&runner));
    onStartState.selfStop.awaitAttemptOrAbort("stop from on_start");

    EXPECT_EQ(-1, onStartState.selfStop.result);
    EXPECT_EQ(EDEADLK, onStartState.selfStop.errcode);
    EXPECT_TRUE(onStartState.selfStop.runningAfterStop);

    EXPECT_EQ(0, aeron_agent_stop(&runner)) << aeron_errmsg();
    EXPECT_EQ(AERON_AGENT_STATE_STOPPED, runner.state);
    EXPECT_EQ(0, aeron_agent_close(&runner));
}

class AgentStopFromOwnThreadInStateTest : public testing::TestWithParam<uint8_t>
{
};

INSTANTIATE_TEST_SUITE_P(
    AnyRunnerState,
    AgentStopFromOwnThreadInStateTest,
    testing::Values(
        AERON_AGENT_STATE_INITED,
        AERON_AGENT_STATE_STARTED,
        AERON_AGENT_STATE_STOPPING,
        AERON_AGENT_STATE_STOPPED));

TEST_P(AgentStopFromOwnThreadInStateTest, shouldRejectStopFromItsOwnThreadWhateverTheRunnerState)
{
    struct in_state_t
    {
        aeron_agent_runner_t *runner;
        std::atomic<bool> stateSet{ false };
        self_stop_result_t selfStop;
    };

    aeron_agent_runner_t runner = {};
    in_state_t inState;
    inState.runner = &runner;

    aeron_agent_do_work_func_t do_work = [](void *state)
    {
        auto s = static_cast<in_state_t *>(state);
        if (s->stateSet.load() && !s->selfStop.attempted.load())
        {
            s->selfStop.attemptStop(s->runner);
        }
        return 0;
    };

    ASSERT_EQ(0, aeron_agent_init(
        &runner, "state-stopper", &inState, nullptr, nullptr, do_work, nullptr, aeron_idle_strategy_noop_idle, nullptr));
    ASSERT_EQ(0, aeron_agent_start(&runner));

    // The atomic flag publishes this write to the agent thread before it attempts the stop.
    runner.state = GetParam();
    inState.stateSet.store(true);
    inState.selfStop.awaitAttemptOrAbort("stop from the agent thread");

    EXPECT_EQ(-1, inState.selfStop.result);
    EXPECT_EQ(EDEADLK, inState.selfStop.errcode);
    EXPECT_TRUE(inState.selfStop.runningAfterStop);

    runner.state = AERON_AGENT_STATE_STARTED;
    EXPECT_EQ(0, aeron_agent_stop(&runner)) << aeron_errmsg();
    EXPECT_EQ(AERON_AGENT_STATE_STOPPED, runner.state);
    EXPECT_EQ(0, aeron_agent_close(&runner));
}

TEST_F(AgentTest, shouldReportRunsOnCurrentThreadOnlyForTheRunnerOnItsOwnThread)
{
    struct identity_state_t
    {
        aeron_agent_runner_t *runner;
        aeron_agent_runner_t *otherRunner;
        std::atomic<bool> checked{ false };
        bool ownRunner = false;
        bool otherRunnerOnThisThread = true;
    };

    aeron_agent_runner_t runner = {};
    aeron_agent_runner_t otherRunner = {};
    identity_state_t identity;
    identity.runner = &runner;
    identity.otherRunner = &otherRunner;

    aeron_agent_do_work_func_t do_work = [](void *state)
    {
        auto s = static_cast<identity_state_t *>(state);
        if (!s->checked.load())
        {
            s->ownRunner = aeron_agent_runs_on_current_thread(s->runner);
            s->otherRunnerOnThisThread = aeron_agent_runs_on_current_thread(s->otherRunner);
            s->checked.store(true);
        }
        return 0;
    };

    ASSERT_EQ(0, aeron_agent_init(
        &runner, "identity", &identity, nullptr, nullptr, do_work, nullptr, aeron_idle_strategy_noop_idle, nullptr));
    ASSERT_EQ(0, aeron_agent_start(&runner));
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!identity.checked.load())
    {
        if (std::chrono::steady_clock::now() > deadline)
        {
            std::fprintf(stderr, "agent did not run do_work within 5s\n");
            std::abort();
        }
        std::this_thread::yield();
    }

    EXPECT_TRUE(identity.ownRunner);
    EXPECT_FALSE(identity.otherRunnerOnThisThread);
    EXPECT_FALSE(aeron_agent_runs_on_current_thread(&runner));
    EXPECT_FALSE(aeron_agent_runs_on_current_thread(nullptr));

    EXPECT_EQ(0, aeron_agent_stop(&runner));
    EXPECT_EQ(0, aeron_agent_close(&runner));
}

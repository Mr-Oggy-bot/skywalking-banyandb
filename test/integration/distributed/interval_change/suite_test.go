// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

// Package interval_change_test checks that a cluster keeps every row queryable by its own time
// after the segment interval of a group is changed.
package interval_change_test

import (
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/gleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/apache/skywalking-banyandb/pkg/grpchelper"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/pool"
	"github.com/apache/skywalking-banyandb/pkg/test"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
	"github.com/apache/skywalking-banyandb/pkg/test/gmatcher"
	"github.com/apache/skywalking-banyandb/pkg/test/setup"
	integration_distributed "github.com/apache/skywalking-banyandb/test/integration/distributed"
)

var (
	connection  *grpc.ClientConn
	stopCluster func()
	goods       []gleak.Goroutine
	// lifecycleArgs run the lifecycle command on the hot node.
	lifecycleArgs []string
)

func TestSegmentIntervalChange(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Distributed Segment Interval Change Suite", Label(integration_distributed.Labels...))
}

var _ = BeforeSuite(func() {
	Expect(logger.Init(logger.Logging{Env: "dev", Level: flags.LogLevel})).To(Succeed())
	pool.EnableStackTracking(true)
	goods = gleak.Goroutines()
	tmpDir, tmpDirCleanup, tmpErr := test.NewSpace()
	Expect(tmpErr).NotTo(HaveOccurred())
	discovery := setup.NewDiscoveryFileWriter(tmpDir)
	config := setup.PropertyClusterConfig(discovery)
	flushAtOnce := []string{"--measure-flush-timeout=0s", "--stream-flush-timeout=0s", "--trace-flush-timeout=0s"}
	By("Starting the hot data node")
	hotAddr, hotDir, _, closeHotNode := setup.DataNodeWithAddrAndDir(config, append([]string{"--node-labels", "type=hot"}, flushAtOnce...)...)
	By("Starting the warm data node")
	_, _, _, closeWarmNode := setup.DataNodeWithAddrAndDir(config, append([]string{"--node-labels", "type=warm", "--has-meta-role=false"}, flushAtOnce...)...)
	By("Starting the liaison")
	liaisonAddr, closeLiaison := setup.LiaisonNode(config, "--data-node-selector", "type=hot")
	stopCluster = func() {
		closeLiaison()
		closeHotNode()
		closeWarmNode()
		tmpDirCleanup()
	}
	lifecycleArgs = []string{
		"--grpc-addr", hotAddr, "--stream-root-path", hotDir, "--measure-root-path", hotDir, "--trace-root-path", hotDir,
		"--node-discovery-mode=file", "--node-discovery-file-path=" + discovery.Path(),
	}
	var connErr error
	connection, connErr = grpchelper.Conn(liaisonAddr, 10*time.Second, grpc.WithTransportCredentials(insecure.NewCredentials()))
	Expect(connErr).NotTo(HaveOccurred())
})

var _ = AfterSuite(func() {
	if connection != nil {
		Expect(connection.Close()).To(Succeed())
	}
})

var _ = ReportAfterSuite("Distributed Segment Interval Change Suite", func(report Report) {
	if report.SuiteSucceeded {
		if stopCluster != nil {
			stopCluster()
		}
		Eventually(gleak.Goroutines, flags.EventuallyTimeout).ShouldNot(gleak.HaveLeaked(goods))
		Eventually(pool.AllRefsCount, flags.EventuallyTimeout).Should(gmatcher.HaveZeroRef())
	}
})

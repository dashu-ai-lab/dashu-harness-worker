package worker

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst"
)

// 夹具字段只取评审稿已有坐标与摘要；测试不依赖网络或外部 SDK。
const (
	fixtureProofRef   = "proof1"
	fixtureOperation  = "operation1"
	fixtureSubmission = "submission1"
	fixtureArtifactID = "artifact1"
	fixtureVersionID  = "version1"
)

func fixtureDigest(b byte) string { return "sha256:" + strings.Repeat(string([]byte{b}), 64) }

func fixtureArtifactBinding() ArtifactBinding {
	d := fixtureDigest('a')
	return ArtifactBinding{
		Tenant: "tenant", Environment: "environment", Task: "task1", Attempt: "attempt1",
		Claim: "claim1", Epoch: "1", SourceKind: ArtifactSourceBackground,
		Purpose: ArtifactPurposeRelease, Deadline: "2026-12-31T00:00:00Z",
		Worker: "worker", Lane: "lane", Config: Ref{"config", "v2", d},
		Invocation: "invocation1", Model: Ref{"model", "v2", d},
	}
}

func fixtureArtifactIntent() ArtifactIntent {
	return ArtifactIntent{Binding: fixtureArtifactBinding(),
		ManifestDigest: fixtureDigest('b'), BindingDigest: fixtureDigest('c')}
}

func fixtureArtifactEligibility(q ArtifactEligibilityQuery, b ArtifactBinding) ArtifactEligibility {
	return ArtifactEligibility{
		Claim: b.Claim, Epoch: b.Epoch, Worker: b.Worker, Invocation: b.Invocation,
		ManifestDigest: q.ManifestDigest, Stage: q.Stage,
		LeaseExpires: "2026-12-30T23:00:00Z", Expires: "2026-12-31T00:00:00Z",
		SourceFact: ArtifactEmptyExternalFact,
		GatewayFact: ArtifactGatewayFact{Dispatch: "dispatch1", RequestDigest: fixtureDigest('d'),
			State: ArtifactGatewayConfirmed, Model: b.Model},
	}
}

func fixtureArtifactProof(i ArtifactIntent, proofRef string) ArtifactProof {
	b := i.Binding
	return ArtifactProof{
		Tenant: b.Tenant, Environment: b.Environment, Task: b.Task, Attempt: b.Attempt,
		SourceKind: ArtifactSourceBackground, Execution: b.Claim, Epoch: b.Epoch,
		Purpose: ArtifactPurposeRelease, Submission: fixtureSubmission,
		SubmissionKey: "submissionkey1", CommitKey: "commitkey1",
		ManifestDigest: i.ManifestDigest, Binding: b, RequestDigest: fixtureDigest('e'),
		ProofRef: proofRef, Operation: fixtureOperation, Committed: "2026-12-30T22:00:00Z",
		Artifacts: []ProofArtifact{{ID: fixtureArtifactID, Version: fixtureVersionID,
			Digest: fixtureDigest('f'), Size: 12, Role: "PRIMARY"}},
	}
}

func fixtureArtifactIntegrity() ArtifactIntegrity {
	return ArtifactIntegrity{Evidence: "evidence1", Versions: []string{fixtureVersionID},
		Retention: "retention1", Expires: "2026-12-31T00:00:00Z"}
}

func fixtureArtifactExactRefs() []Ref {
	return []Ref{{ID: fixtureArtifactID, Version: fixtureVersionID, Digest: fixtureDigest('f')}}
}

func fixtureArtifactFact() ArtifactLookup {
	return ArtifactLookup{EvidenceUse: EvidenceUseFact,
		Operation: &ArtifactOperation{ID: fixtureOperation, Submission: fixtureSubmission,
			Status: "SUCCEEDED", Proof: fixtureProofRef, Artifacts: fixtureArtifactExactRefs()}}
}

func fixtureArtifactAcceptance(i ArtifactIntent) ArtifactLookup {
	p, integrity := fixtureArtifactProof(i, fixtureProofRef), fixtureArtifactIntegrity()
	return ArtifactLookup{EvidenceUse: EvidenceUseAcceptance, Proof: &p, Integrity: &integrity}
}

func fixtureArtifactCommit() ArtifactOperation {
	return ArtifactOperation{ID: fixtureOperation, Submission: fixtureSubmission,
		Status: "SUCCEEDED", Proof: fixtureProofRef, Artifacts: fixtureArtifactExactRefs()}
}

// artifactPortsFixture 记录调用顺序与提交正文，供反例断言状态与副作用。
type artifactPortsFixture struct {
	elig   func(ArtifactEligibilityQuery) (ArtifactEligibility, error)
	fact   func(ArtifactLookupQuery) (ArtifactLookup, error)
	acc    func(ArtifactLookupQuery) (ArtifactLookup, error)
	commit func(ArtifactCommitRequest) (ArtifactOperation, error)
	calls  []string
	bodies []string
	intent ArtifactIntent
}

func newArtifactPorts(i ArtifactIntent) *artifactPortsFixture {
	f := &artifactPortsFixture{intent: i}
	f.elig = func(q ArtifactEligibilityQuery) (ArtifactEligibility, error) {
		return fixtureArtifactEligibility(q, i.Binding), nil
	}
	f.fact = func(ArtifactLookupQuery) (ArtifactLookup, error) { return fixtureArtifactFact(), nil }
	f.acc = func(ArtifactLookupQuery) (ArtifactLookup, error) { return fixtureArtifactAcceptance(i), nil }
	f.commit = func(ArtifactCommitRequest) (ArtifactOperation, error) { return fixtureArtifactCommit(), nil }
	return f
}

func (f *artifactPortsFixture) Eligibility(_ context.Context, q ArtifactEligibilityQuery) (
	ArtifactEligibility, error,
) {
	f.calls = append(f.calls, "ELIGIBILITY:"+q.Stage)
	return f.elig(q)
}

func (f *artifactPortsFixture) Lookup(_ context.Context, q ArtifactLookupQuery) (ArtifactLookup, error) {
	if q.EvidenceUse == EvidenceUseAcceptance {
		f.calls = append(f.calls, "ACCEPTANCE:"+q.ProofRef)
		return f.acc(q)
	}
	f.calls = append(f.calls, "FACT")
	return f.fact(q)
}

func (f *artifactPortsFixture) Commit(_ context.Context, r ArtifactCommitRequest) (
	ArtifactOperation, error,
) {
	raw, err := json.Marshal(r)
	if err != nil {
		return ArtifactOperation{}, ErrInvalid
	}
	f.bodies, f.calls = append(f.bodies, string(raw)), append(f.calls, "COMMIT")
	return f.commit(r)
}

// 提交正文只含评审稿两个必填摘要；不申请保护、不发送网关回执引用。
func assertNoForbiddenArtifactKeys(t *testing.T, f *artifactPortsFixture) {
	t.Helper()
	for _, body := range f.bodies {
		for _, key := range []string{"gateway_receipt_ref", "evidence_ref", "accept_before",
			"hold_ref", "integrity", "billing", "audit", "task_status"} {
			if strings.Contains(body, key) {
				t.Fatalf("commit body sent forbidden key %s: %s", key, body)
			}
		}
		var obj map[string]json.RawMessage
		if json.Unmarshal([]byte(body), &obj) != nil || len(obj) != 2 ||
			obj["manifest_digest"] == nil || obj["binding_digest"] == nil {
			t.Fatalf("commit body is not the strict two-field request: %s", body)
		}
	}
	for _, call := range f.calls {
		if strings.HasPrefix(call, "HOLD") || strings.HasPrefix(call, "INTEGRITY") {
			t.Fatalf("worker requested acceptance protection: %s", call)
		}
	}
}

// 严格解码 14 必填绑定字段；缺项、错值、额外键与越界 epoch 都拒绝。
func TestArtifactBindingDecodesFourteenRequiredFields(t *testing.T) {
	valid, err := json.Marshal(fixtureArtifactBinding())
	if err != nil {
		t.Fatal(err)
	}
	if got, err := DecodeArtifactBinding(valid); err != nil || got != fixtureArtifactBinding() {
		t.Fatalf("canonical binding rejected: %v %+v", err, got)
	}
	for _, field := range []string{
		"tenant_id", "environment_ref", "task_id", "attempt_id", "claim_id", "epoch",
		"source_kind", "purpose", "deadline_at", "worker_ref", "lane_key",
		"effective_runtime_config_ref", "invocation_id", "model_ref",
	} {
		t.Run("missing "+field, func(t *testing.T) {
			var obj map[string]json.RawMessage
			if json.Unmarshal(valid, &obj) != nil {
				t.Fatal("fixture binding is invalid")
			}
			delete(obj, field)
			raw, err := json.Marshal(obj)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := DecodeArtifactBinding(raw); !errors.Is(err, ErrInvalid) {
				t.Fatalf("missing %s produced a binding: %v", field, err)
			}
		})
	}
	for _, tc := range []struct {
		name  string
		apply func(map[string]any)
	}{
		{"source_kind 非 BACKGROUND", func(m map[string]any) { m["source_kind"] = "LOCAL" }},
		{"purpose 非 RELEASE", func(m map[string]any) { m["purpose"] = "DRAFT" }},
		{"invocation_id 缺失值", func(m map[string]any) { m["invocation_id"] = "" }},
		{"model_ref 非法摘要", func(m map[string]any) {
			m["model_ref"] = map[string]any{"id": "model", "version_id": "v2", "digest": "bad"}
		}},
		{"epoch 前导零", func(m map[string]any) { m["epoch"] = "01" }},
		{"epoch 越界", func(m map[string]any) { m["epoch"] = "9999999999999999999" }},
		{"deadline_at 非法", func(m map[string]any) { m["deadline_at"] = "not-a-time" }},
		{"额外 gateway_receipt_ref", func(m map[string]any) { m["gateway_receipt_ref"] = "receipt" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var obj map[string]any
			if json.Unmarshal(valid, &obj) != nil {
				t.Fatal("fixture binding is invalid")
			}
			tc.apply(obj)
			raw, err := json.Marshal(obj)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := DecodeArtifactBinding(raw); !errors.Is(err, ErrInvalid) {
				t.Fatalf("counterexample accepted: %v", err)
			}
		})
	}
}

// 四阶段资格逐次核验；COMMIT／FINALIZE 固定先 FACT 再以 proof_ref 查 ACCEPTANCE。
func TestArtifactStageQualificationAndTwoStepOrder(t *testing.T) {
	for _, tc := range []struct {
		stage, state, proof string
		wantCalls           []string
		wantCommits         int
		wantRefs            bool
	}{
		{ArtifactStageReserve, ArtifactStateEligible, "", []string{"ELIGIBILITY:RESERVE"}, 0, false},
		{ArtifactStageUpload, ArtifactStateEligible, "", []string{"ELIGIBILITY:UPLOAD"}, 0, false},
		{ArtifactStageFinalize, ArtifactStateVerified, fixtureProofRef,
			[]string{"ELIGIBILITY:FINALIZE", "FACT", "ACCEPTANCE:proof1"}, 0, true},
		{ArtifactStageCommit, ArtifactStateVerified, fixtureProofRef,
			[]string{"ELIGIBILITY:COMMIT", "FACT", "ACCEPTANCE:proof1", "COMMIT"}, 1, true},
	} {
		t.Run(tc.stage, func(t *testing.T) {
			intent := fixtureArtifactIntent()
			f := newArtifactPorts(intent)
			rev, err := (ArtifactReviewer{Ports: f}).Review(t.Context(), tc.stage, intent)
			if err != nil || rev.State != tc.state || rev.ProofRef != tc.proof ||
				rev.CommitSent != (tc.wantCommits == 1) || len(f.calls) != len(tc.wantCalls) {
				t.Fatalf("unexpected review: %+v err=%v calls=%v", rev, err, f.calls)
			}
			for i, want := range tc.wantCalls {
				if f.calls[i] != want {
					t.Fatalf("call %d = %s, want %s", i, f.calls[i], want)
				}
			}
			if len(f.bodies) != tc.wantCommits {
				t.Fatalf("commit side effects = %d, want %d", len(f.bodies), tc.wantCommits)
			}
			hasRefs := len(rev.ExactRefs) == 1 && rev.ExactRefs[0] == fixtureArtifactExactRefs()[0]
			if tc.wantRefs != hasRefs {
				t.Fatalf("exact version refs not taken from authoritative proof: %+v", rev.ExactRefs)
			}
			assertNoForbiddenArtifactKeys(t, f)
		})
	}
}

func dependencyFault(code int) error {
	return specconst.Fail(code, "", context.DeadlineExceeded)
}

// 404、超时、证据不匹配、未决、缺发送事实均不进入 COMMIT，也不生成确切版本 Ref。
type artifactCounterexample struct {
	name, state    string
	mutate         func(*artifactPortsFixture)
	wantCode       int
	wantAcceptance bool
	wantCause      bool
	wantCommit     bool
}

func artifactCounterexamplesA() []artifactCounterexample {
	return []artifactCounterexample{
		{"资格 404", ArtifactStateReconciling,
			func(f *artifactPortsFixture) {
				f.elig = func(ArtifactEligibilityQuery) (ArtifactEligibility, error) {
					return ArtifactEligibility{}, dependencyFault(specconst.CodeNotFound)
				}
			}, specconst.CodeNotFound, false, true, false},
		{"资格超时未决", ArtifactStateReconciling,
			func(f *artifactPortsFixture) {
				f.elig = func(ArtifactEligibilityQuery) (ArtifactEligibility, error) {
					return ArtifactEligibility{}, dependencyFault(specconst.CodeUpstreamTimeout)
				}
			}, specconst.CodeUpstreamTimeout, false, true, false},
		{"gateway_fact.state 未确认", ArtifactStateReconciling,
			func(f *artifactPortsFixture) {
				base := f.elig
				f.elig = func(q ArtifactEligibilityQuery) (ArtifactEligibility, error) {
					v, err := base(q)
					v.GatewayFact.State = "UNKNOWN"
					return v, err
				}
			}, specconst.CodeInternalError, false, false, false},
		{"缺 invocation_id", ArtifactStateReconciling,
			func(f *artifactPortsFixture) {
				base := f.elig
				f.elig = func(q ArtifactEligibilityQuery) (ArtifactEligibility, error) {
					v, err := base(q)
					v.Invocation = ""
					return v, err
				}
			}, specconst.CodeInternalError, false, false, false},
		{"FACT 404", ArtifactStateEligible,
			func(f *artifactPortsFixture) {
				f.fact = func(ArtifactLookupQuery) (ArtifactLookup, error) {
					return ArtifactLookup{}, dependencyFault(specconst.CodeNotFound)
				}
			}, specconst.CodeNotFound, false, true, false},
		{"FACT 超时", ArtifactStateEligible,
			func(f *artifactPortsFixture) {
				f.fact = func(ArtifactLookupQuery) (ArtifactLookup, error) {
					return ArtifactLookup{}, dependencyFault(specconst.CodeUpstreamTimeout)
				}
			}, specconst.CodeUpstreamTimeout, false, true, false},
		{"FACT 未决操作无 proof_ref", ArtifactStateEligible,
			func(f *artifactPortsFixture) {
				f.fact = func(ArtifactLookupQuery) (ArtifactLookup, error) {
					return ArtifactLookup{EvidenceUse: EvidenceUseFact,
						Operation: &ArtifactOperation{ID: fixtureOperation,
							Submission: fixtureSubmission, Status: "VERIFYING"}}, nil
				}
			}, specconst.CodeInternalError, false, false, false},
	}
}

func artifactCounterexamplesB() []artifactCounterexample {
	return []artifactCounterexample{
		{"ACCEPTANCE 404", ArtifactStateEligible,
			func(f *artifactPortsFixture) {
				f.acc = func(ArtifactLookupQuery) (ArtifactLookup, error) {
					return ArtifactLookup{}, dependencyFault(specconst.CodeNotFound)
				}
			}, specconst.CodeNotFound, true, true, false},
		{"ACCEPTANCE 超时", ArtifactStateEligible,
			func(f *artifactPortsFixture) {
				f.acc = func(ArtifactLookupQuery) (ArtifactLookup, error) {
					return ArtifactLookup{}, dependencyFault(specconst.CodeUpstreamTimeout)
				}
			}, specconst.CodeUpstreamTimeout, true, true, false},
		{"原证明错绑", ArtifactStateEligible,
			func(f *artifactPortsFixture) {
				base := f.acc
				f.acc = func(q ArtifactLookupQuery) (ArtifactLookup, error) {
					v, err := base(q)
					v.Proof.Task = "other-task"
					return v, err
				}
			}, specconst.CodeInternalError, true, false, false},
		{"完整性版本不匹配", ArtifactStateEligible,
			func(f *artifactPortsFixture) {
				base := f.acc
				f.acc = func(q ArtifactLookupQuery) (ArtifactLookup, error) {
					v, err := base(q)
					v.Integrity.Versions = []string{"other-version"}
					return v, err
				}
			}, specconst.CodeInternalError, true, false, false},
		{"ACCEPTANCE 混带操作", ArtifactStateEligible,
			func(f *artifactPortsFixture) {
				base := f.acc
				f.acc = func(q ArtifactLookupQuery) (ArtifactLookup, error) {
					v, err := base(q)
					v.Operation = &ArtifactOperation{ID: fixtureOperation,
						Submission: fixtureSubmission, Status: "VERIFYING"}
					return v, err
				}
			}, specconst.CodeInternalError, true, false, false},
		{"提交回执 Ref 集不匹配", ArtifactStateReconciling,
			func(f *artifactPortsFixture) {
				f.commit = func(ArtifactCommitRequest) (ArtifactOperation, error) {
					v := fixtureArtifactCommit()
					v.Artifacts[0].Version = "other-version"
					return v, nil
				}
			}, specconst.CodeInternalError, true, false, true},
	}
}

func TestArtifactCommitRefusesUndecidedEvidence(t *testing.T) {
	for _, tc := range append(artifactCounterexamplesA(), artifactCounterexamplesB()...) {
		t.Run(tc.name, func(t *testing.T) {
			intent := fixtureArtifactIntent()
			f := newArtifactPorts(intent)
			tc.mutate(f)
			rev, err := (ArtifactReviewer{Ports: f}).Review(t.Context(), ArtifactStageCommit, intent)
			code, message, ok := specconst.CodeOf(err)
			if !ok || code != tc.wantCode || message == "" {
				t.Fatalf("error lacks registered code or safe description: %v", err)
			}
			if _, registered := specconst.RegisteredCodes()[code]; !registered {
				t.Fatalf("unregistered code %d", code)
			}
			if specconst.StatusOf(code) != code/1000 {
				t.Fatal("synchronous status equality broken")
			}
			if tc.wantCause && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("diagnostic cause chain lost")
			}
			if rev.CommitSent != tc.wantCommit || (len(f.bodies) != 0) != tc.wantCommit ||
				len(rev.ExactRefs) != 0 ||
				rev.ProofRef != "" || rev.AcceptanceQueried != tc.wantAcceptance ||
				rev.State != tc.state {
				t.Fatalf("rejection changed state or side effects: %+v calls=%v", rev, f.calls)
			}
			assertNoForbiddenArtifactKeys(t, f)
		})
	}
}

// 202 只记受理中：不展示成功、不生成已接纳版本 Ref，且未接线不伪造回执。
func TestArtifactAccepted202AndUnwiredDownstream(t *testing.T) {
	t.Run("202 受理中", func(t *testing.T) {
		intent := fixtureArtifactIntent()
		f := newArtifactPorts(intent)
		f.commit = func(ArtifactCommitRequest) (ArtifactOperation, error) {
			return ArtifactOperation{ID: fixtureOperation, Submission: fixtureSubmission,
				Status: "ACCEPTED"}, nil
		}
		rev, err := (ArtifactReviewer{Ports: f}).Review(t.Context(), ArtifactStageCommit, intent)
		if !errors.Is(err, ErrAcceptedPending) || rev.State != ArtifactStateAccepted ||
			len(rev.ExactRefs) != 0 || !rev.CommitSent || len(f.bodies) != 1 {
			t.Fatalf("202 was shown as success: %+v err=%v", rev, err)
		}
		if _, message, ok := specconst.CodeOf(err); !ok || message == "" {
			t.Fatal("202 report lacks registered code and safe description")
		}
		if CandidateEnabled(CandidateREL05, true) || len(CandidateRoutes()) != 0 {
			t.Fatal("202 enabled a pending candidate")
		}
		assertNoForbiddenArtifactKeys(t, f)
	})
	t.Run("下游未接线", func(t *testing.T) {
		intent := fixtureArtifactIntent()
		rev, err := (ArtifactReviewer{Ports: UnwiredArtifactPorts{}}).Review(
			t.Context(), ArtifactStageCommit, intent)
		code, message, ok := specconst.CodeOf(err)
		if !ok || code != specconst.CodeAuthorizationDown || message == "" ||
			!errors.Is(err, ErrUnavailable) || !errors.Is(err, ErrDownstreamUnwired) {
			t.Fatalf("unwired downstream did not return formal dependency error: %v", err)
		}
		if rev.CommitSent || rev.State != ArtifactStateReconciling || len(rev.ExactRefs) != 0 {
			t.Fatalf("unwired downstream forged success: %+v", rev)
		}
		elig, e1 := (UnwiredArtifactPorts{}).Eligibility(t.Context(), ArtifactEligibilityQuery{})
		lookup, e2 := (UnwiredArtifactPorts{}).Lookup(t.Context(), ArtifactLookupQuery{})
		op, e3 := (UnwiredArtifactPorts{}).Commit(t.Context(), ArtifactCommitRequest{})
		if e1 == nil || e2 == nil || e3 == nil || elig != (ArtifactEligibility{}) ||
			lookup != (ArtifactLookup{}) || op.ID != "" || len(op.Artifacts) != 0 {
			t.Fatal("unwired downstream returned mock success or empty authoritative list")
		}
		if CandidateEnabled(CandidateBGCases, true) || len(CandidateRoutes()) != 0 {
			t.Fatal("unwired downstream registered candidate routes")
		}
	})
}

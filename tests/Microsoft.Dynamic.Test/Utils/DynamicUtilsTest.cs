// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the Apache 2.0 License.
// See the LICENSE file in the project root for more information.

using System;
using System.Dynamic;
using System.Linq.Expressions;
using System.Runtime.CompilerServices;
using System.Threading;

using Microsoft.Scripting.Utils;
using NUnit.Framework;
using Assert = NUnit.Framework.Assert;

namespace Microsoft.Dynamic.Test.Utils {
    using Rule = Func<CallSite, object, object>;

    [TestFixture]
    public class DynamicUtilsTest {
        private sealed class CountingBinder : DynamicMetaObjectBinder {
            private int _count;

            public override DynamicMetaObject Bind(DynamicMetaObject target, DynamicMetaObject[] args) {
                return new DynamicMetaObject(Expression.Constant(++_count, typeof(object)),
                    BindingRestrictions.GetTypeRestriction(target.Expression, typeof(string)));
            }
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static WeakReference PromoteRule(bool consume) {
            var binder = new CountingBinder();
            var site = CallSite<Rule>.Create(binder);
            object[] args = { "input" };
            var interpreted = binder.LightBind<Rule>(args, 0);

            // The first rule starts compiling. Update uses the standard binder instead
            // of LightBind, leaving the compiled first rule pending on this thread.
            Assert.That(SpinWait.SpinUntil(() => (int)interpreted(site, args[0]) == 2, 10000), Is.True);
            if (consume) {
                GC.Collect();
                var compiled = binder.LightBind<Rule>(args, 0);
                Assert.That(compiled(site, args[0]), Is.EqualTo(1));
                GC.KeepAlive(interpreted);
            }
            return new WeakReference(binder);
        }

        [Test]
        public void UnclaimedCompiledRuleDoesNotRootBinder() {
            var binder = PromoteRule(false);
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            Assert.That(binder.IsAlive, Is.False);
        }

        [Test]
        public void LiveInterpretedRuleCanStillHandOffCompiledTarget() {
            PromoteRule(true);
        }
    }
}

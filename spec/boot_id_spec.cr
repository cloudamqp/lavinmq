require "./spec_helper"

describe LavinMQ::BootId do
  it "tells a reboot from a restart in the same boot" do
    with_datadir do |dir|
      # No stored boot can't be told from a reboot
      LavinMQ::BootId.rebooted?(dir).should be_true
      LavinMQ::BootId.store(dir)
      LavinMQ::BootId.rebooted?(dir).should be_false
      File.write(File.join(dir, LavinMQ::BootId::FILE), "an-earlier-boot")
      LavinMQ::BootId.rebooted?(dir).should be_true
      # Torn by a power loss
      File.write(File.join(dir, LavinMQ::BootId::FILE), "")
      LavinMQ::BootId.rebooted?(dir).should be_true
    end
  end

  it "records the boot only once the load succeeded" do
    with_datadir do |dir|
      File.write(File.join(dir, LavinMQ::BootId::FILE), "an-earlier-boot")
      expect_raises(Exception, "load failed") do
        LavinMQ::BootId.load(dir) do |rebooted|
          rebooted.should be_true
          raise "load failed"
        end
      end
      LavinMQ::BootId.rebooted?(dir).should be_true
      # Loaded, but not everything recovered
      LavinMQ::BootId.load(dir) { false }
      LavinMQ::BootId.rebooted?(dir).should be_true
      LavinMQ::BootId.load(dir) { true }
      LavinMQ::BootId.rebooted?(dir).should be_false
    end
  end

  it "is never replicated nor removed by a follower's full sync" do
    LavinMQ::Clustering::NODE_LOCAL_FILES.should contain LavinMQ::BootId::FILE
  end
end
